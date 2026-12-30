//! Multiplexed out-of-band IPv4 bootstrap interface (`usb4-oob0`) over `Kind::OobPacket`.

use crate::{Error, NodeId, Result};
use std::{
    fs::File,
    os::{fd::AsRawFd, fd::RawFd, unix::net::UnixDatagram},
};

#[cfg(test)]
mod tests;

#[cfg(target_os = "linux")]
use std::{
    fs::OpenOptions,
    io::{Read, Write},
    mem::size_of,
    os::{
        fd::{FromRawFd, OwnedFd},
        unix::fs::OpenOptionsExt,
    },
};

#[cfg(target_os = "linux")]
const TUNSETIFF: libc::Ioctl = 0x4004_54ca_u32 as libc::Ioctl;
#[cfg(target_os = "linux")]
const IFF_TUN: libc::c_short = 0x0001;
#[cfg(target_os = "linux")]
const IFF_NO_PI: libc::c_short = 0x1000;

#[cfg(target_os = "linux")]
#[repr(C)]
struct IfReq {
    ifr_name: [u8; 16],
    ifr_flags: libc::c_short,
    _pad: [u8; 22],
}

#[cfg(target_os = "linux")]
const _: () = assert!(size_of::<IfReq>() == 40);

#[cfg(target_os = "linux")]
#[repr(C)]
#[derive(Clone, Copy)]
union Ifru {
    addr: libc::sockaddr_in,
    mtu: libc::c_int,
    flags: libc::c_short,
    _pad: [u8; 24],
}

#[cfg(target_os = "linux")]
#[repr(C)]
struct IfReqConfig {
    ifr_name: [u8; 16],
    ifr_ifru: Ifru,
}

#[cfg(target_os = "linux")]
const _: () = assert!(size_of::<IfReqConfig>() == 40);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OobConfig {
    pub prefix: [u8; 3],
    pub mtu: usize,
    pub local_node: NodeId,
    pub peers: Vec<NodeId>,
}

impl OobConfig {
    pub fn new(local_node: NodeId, peers: Vec<NodeId>) -> Self {
        Self {
            prefix: [10, 254, 0],
            mtu: 1500,
            local_node,
            peers,
        }
    }

    pub fn parse_subnet(raw: &str) -> Result<[u8; 3]> {
        let mut octets = [0u8; 3];
        let mut parts = raw.trim().split('.');
        for slot in &mut octets {
            let part = parts
                .next()
                .ok_or_else(|| Error::Config("OOB subnet must have three octets (A.B.C)".into()))?;
            *slot = part
                .parse::<u8>()
                .map_err(|_| Error::Config("invalid OOB subnet octet".into()))?;
        }
        if parts.next().is_some() {
            return Err(Error::Config(
                "OOB subnet must have exactly three octets (A.B.C)".into(),
            ));
        }
        Ok(octets)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OobDest {
    Node(NodeId),
    Broadcast,
}

/// Compute the `<prefix>.(node + 1)` IPv4 address for a cluster node on a `/24` OOB subnet.
pub fn node_ipv4(prefix: [u8; 3], node: NodeId) -> Result<[u8; 4]> {
    if node >= 254 {
        return Err(Error::Config(
            "OOB node ID must be < 254 for /24 addressing".into(),
        ));
    }
    Ok([prefix[0], prefix[1], prefix[2], (node + 1) as u8])
}

/// Inspect an IPv4 packet's destination (`prefix.(node + 1)`, `.255` broadcast) and return
/// the target cluster node(s).
pub fn route_ipv4_packet(pkt: &[u8], prefix: [u8; 3], local_node: NodeId) -> Option<OobDest> {
    if pkt.len() < 20 || (pkt[0] >> 4) != 4 || pkt[16..19] != prefix {
        return None;
    }
    let last = pkt[19];
    if last == 255 {
        Some(OobDest::Broadcast)
    } else if last >= 1 {
        let target = u32::from(last - 1);
        (target != local_node).then_some(OobDest::Node(target))
    } else {
        None
    }
}

pub trait OobDevice: Send {
    fn raw_fd(&self) -> RawFd;
    fn try_read_packet(&mut self, buf: &mut [u8]) -> Result<Option<usize>>;
    fn try_write_packet(&mut self, pkt: &[u8]) -> Result<bool>;
}

/// Linux `/dev/net/tun` layer-3 IP device (`IFF_TUN | IFF_NO_PI`).
pub struct TunDevice {
    #[cfg(target_os = "linux")]
    file: File,
    #[cfg(not(target_os = "linux"))]
    _dummy: Option<File>,
    name: String,
}

impl TunDevice {
    pub fn open(ifname: &str) -> Result<Self> {
        #[cfg(target_os = "linux")]
        {
            if ifname.is_empty()
                || ifname.len() > 15
                || !ifname.is_ascii()
                || ifname.bytes().any(|b| b == 0)
            {
                return Err(Error::InvalidArg(
                    "TUN interface name must be 1..=15 non-NUL ASCII bytes",
                ));
            }
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .custom_flags(libc::O_RDWR | libc::O_NONBLOCK | libc::O_CLOEXEC)
                .open("/dev/net/tun")?;
            let mut req = IfReq {
                ifr_name: [0u8; 16],
                ifr_flags: IFF_TUN | IFF_NO_PI,
                _pad: [0u8; 22],
            };
            req.ifr_name[..ifname.len()].copy_from_slice(ifname.as_bytes());
            // SAFETY: `file` is a valid `/dev/net/tun` descriptor and `req` is an initialized `ifreq`.
            if unsafe { libc::ioctl(file.as_raw_fd(), TUNSETIFF, &mut req) } < 0 {
                return Err(std::io::Error::last_os_error().into());
            }
            let nul = req
                .ifr_name
                .iter()
                .position(|&b| b == 0)
                .unwrap_or(req.ifr_name.len());
            let name = String::from_utf8_lossy(&req.ifr_name[..nul]).into_owned();
            Ok(Self { file, name })
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = ifname;
            Err(Error::Config(
                "OOB TUN interface is Linux-only; macOS uses native USB4-IP interfaces".into(),
            ))
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// Assign `<prefix>.(local_node + 1)/24`, set the MTU, and bring the TUN interface up.
    pub fn configure_ipv4(&self, prefix: [u8; 3], local_node: NodeId, mtu: u16) -> Result<[u8; 4]> {
        #[cfg(target_os = "linux")]
        {
            let ip = node_ipv4(prefix, local_node)?;
            // SAFETY: AF_INET/SOCK_DGRAM socket creation takes no pointers; fd is checked below.
            let sock_raw =
                unsafe { libc::socket(libc::AF_INET, libc::SOCK_DGRAM | libc::SOCK_CLOEXEC, 0) };
            if sock_raw < 0 {
                return Err(std::io::Error::last_os_error().into());
            }
            // SAFETY: `sock_raw` is a newly created owned socket descriptor.
            let sock = unsafe { OwnedFd::from_raw_fd(sock_raw) };

            let make_addr = |octets: [u8; 4]| -> libc::sockaddr_in {
                // SAFETY: zero-initializing `libc::sockaddr_in` is valid for all padding fields.
                let mut sin: libc::sockaddr_in = unsafe { std::mem::zeroed() };
                sin.sin_family = libc::AF_INET as libc::sa_family_t;
                sin.sin_addr = libc::in_addr {
                    s_addr: u32::from_ne_bytes(octets),
                };
                sin
            };

            let mut base_name = [0u8; 16];
            base_name[..self.name.len()].copy_from_slice(self.name.as_bytes());

            // SAFETY: zero-initializing `IfReqConfig` ensures no uninitialized union padding bytes.
            let mut req: IfReqConfig = unsafe { std::mem::zeroed() };
            req.ifr_name = base_name;
            req.ifr_ifru = Ifru {
                addr: make_addr(ip),
            };
            // SAFETY: `sock` is a valid AF_INET socket and `req` is a 40-byte `ifreq` for `SIOCSIFADDR`.
            if unsafe { libc::ioctl(sock.as_raw_fd(), libc::SIOCSIFADDR as libc::Ioctl, &mut req) }
                < 0
            {
                return Err(std::io::Error::last_os_error().into());
            }

            // SAFETY: zeroing union clears trailing bytes before writing smaller union fields.
            req.ifr_ifru = unsafe { std::mem::zeroed() };
            req.ifr_ifru = Ifru {
                addr: make_addr([255, 255, 255, 0]),
            };
            // SAFETY: `sock` is a valid AF_INET socket and `req` is a 40-byte `ifreq` for `SIOCSIFNETMASK`.
            if unsafe {
                libc::ioctl(
                    sock.as_raw_fd(),
                    libc::SIOCSIFNETMASK as libc::Ioctl,
                    &mut req,
                )
            } < 0
            {
                return Err(std::io::Error::last_os_error().into());
            }

            // SAFETY: zeroing union clears trailing bytes before writing `c_int`.
            req.ifr_ifru = unsafe { std::mem::zeroed() };
            req.ifr_ifru = Ifru {
                mtu: libc::c_int::from(mtu),
            };
            // SAFETY: `sock` is a valid AF_INET socket and `req` is a 40-byte `ifreq` for `SIOCSIFMTU`.
            if unsafe { libc::ioctl(sock.as_raw_fd(), libc::SIOCSIFMTU as libc::Ioctl, &mut req) }
                < 0
            {
                return Err(std::io::Error::last_os_error().into());
            }

            // SAFETY: zeroing union before reading flags via `SIOCGIFFLAGS`.
            req.ifr_ifru = unsafe { std::mem::zeroed() };
            // SAFETY: `sock` is a valid AF_INET socket and `req` is a 40-byte `ifreq` for `SIOCGIFFLAGS`.
            if unsafe {
                libc::ioctl(
                    sock.as_raw_fd(),
                    libc::SIOCGIFFLAGS as libc::Ioctl,
                    &mut req,
                )
            } < 0
            {
                return Err(std::io::Error::last_os_error().into());
            }
            // SAFETY: `SIOCGIFFLAGS` populated the `ifr_flags` union member.
            let flags = unsafe { req.ifr_ifru.flags };
            // SAFETY: zeroing union clears trailing bytes before writing `c_short`.
            req.ifr_ifru = unsafe { std::mem::zeroed() };
            req.ifr_ifru = Ifru {
                flags: flags
                    | (libc::IFF_UP as libc::c_short)
                    | (libc::IFF_RUNNING as libc::c_short),
            };
            // SAFETY: `sock` is a valid AF_INET socket and `req` is a 40-byte `ifreq` for `SIOCSIFFLAGS`.
            if unsafe {
                libc::ioctl(
                    sock.as_raw_fd(),
                    libc::SIOCSIFFLAGS as libc::Ioctl,
                    &mut req,
                )
            } < 0
            {
                return Err(std::io::Error::last_os_error().into());
            }

            Ok(ip)
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = (prefix, local_node, mtu);
            Err(Error::Config(
                "OOB TUN interface is Linux-only; macOS uses native USB4-IP interfaces".into(),
            ))
        }
    }
}

impl OobDevice for TunDevice {
    fn raw_fd(&self) -> RawFd {
        #[cfg(target_os = "linux")]
        {
            self.file.as_raw_fd()
        }
        #[cfg(not(target_os = "linux"))]
        {
            self._dummy.as_ref().map_or(-1, AsRawFd::as_raw_fd)
        }
    }

    fn try_read_packet(&mut self, buf: &mut [u8]) -> Result<Option<usize>> {
        #[cfg(target_os = "linux")]
        {
            loop {
                match self.file.read(buf) {
                    Ok(n) => return Ok(Some(n)),
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => return Ok(None),
                    Err(e) => return Err(e.into()),
                }
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = buf;
            Err(Error::Config("OOB TUN interface is Linux-only".into()))
        }
    }

    fn try_write_packet(&mut self, pkt: &[u8]) -> Result<bool> {
        #[cfg(target_os = "linux")]
        {
            loop {
                match self.file.write(pkt) {
                    Ok(n) => return Ok(n == pkt.len()),
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => return Ok(false),
                    Err(e) => return Err(e.into()),
                }
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = pkt;
            Err(Error::Config("OOB TUN interface is Linux-only".into()))
        }
    }
}

/// Nonblocking `UnixDatagram` OOB endpoint for unprivileged tests.
pub struct DatagramOobDevice {
    socket: UnixDatagram,
}

impl DatagramOobDevice {
    pub fn pair() -> Result<(Self, Self)> {
        let (a, b) = UnixDatagram::pair()?;
        a.set_nonblocking(true)?;
        b.set_nonblocking(true)?;
        Ok((Self { socket: a }, Self { socket: b }))
    }

    pub fn send_packet(&self, pkt: &[u8]) -> Result<usize> {
        Ok(self.socket.send(pkt)?)
    }

    pub fn recv_packet(&self, buf: &mut [u8]) -> Result<Option<usize>> {
        match self.socket.recv(buf) {
            Ok(n) => Ok(Some(n)),
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted
                ) =>
            {
                Ok(None)
            }
            Err(e) => Err(e.into()),
        }
    }
}

impl OobDevice for DatagramOobDevice {
    fn raw_fd(&self) -> RawFd {
        self.socket.as_raw_fd()
    }

    fn try_read_packet(&mut self, buf: &mut [u8]) -> Result<Option<usize>> {
        loop {
            match self.socket.recv(buf) {
                Ok(n) => return Ok(Some(n)),
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => return Ok(None),
                Err(e) => return Err(e.into()),
            }
        }
    }

    fn try_write_packet(&mut self, pkt: &[u8]) -> Result<bool> {
        loop {
            match self.socket.send(pkt) {
                Ok(n) => return Ok(n == pkt.len()),
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => return Ok(false),
                Err(e) => return Err(e.into()),
            }
        }
    }
}
