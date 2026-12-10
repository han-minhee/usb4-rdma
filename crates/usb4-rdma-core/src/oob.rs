//! Multiplexed out-of-band IPv4 bootstrap interface (`usb4-oob0`) over `Kind::OobPacket`.

use crate::{Error, NodeId, Result};
use std::{
    fs::{File, OpenOptions},
    io::{Read, Write},
    mem::size_of,
    os::{
        fd::{AsRawFd, RawFd},
        unix::{fs::OpenOptionsExt, net::UnixDatagram},
    },
};

const TUNSETIFF: libc::Ioctl = 0x4004_54ca_u32 as libc::Ioctl;
const IFF_TUN: libc::c_short = 0x0001;
const IFF_NO_PI: libc::c_short = 0x1000;

#[repr(C)]
struct IfReq {
    ifr_name: [u8; 16],
    ifr_flags: libc::c_short,
    _pad: [u8; 22],
}

const _: () = assert!(size_of::<IfReq>() == 40);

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
    file: File,
    name: String,
}

impl TunDevice {
    pub fn open(ifname: &str) -> Result<Self> {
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
        Ok(Self {
            file,
            name: ifname.to_string(),
        })
    }

    pub fn name(&self) -> &str {
        &self.name
    }
}

impl OobDevice for TunDevice {
    fn raw_fd(&self) -> RawFd {
        self.file.as_raw_fd()
    }

    fn try_read_packet(&mut self, buf: &mut [u8]) -> Result<Option<usize>> {
        match self.file.read(buf) {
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

    fn try_write_packet(&mut self, pkt: &[u8]) -> Result<bool> {
        match self.file.write(pkt) {
            Ok(n) => Ok(n == pkt.len()),
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted
                ) =>
            {
                Ok(false)
            }
            Err(e) => Err(e.into()),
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

    fn try_write_packet(&mut self, pkt: &[u8]) -> Result<bool> {
        match self.socket.send(pkt) {
            Ok(n) => Ok(n == pkt.len()),
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted
                ) =>
            {
                Ok(false)
            }
            Err(e) => Err(e.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ipv4_packet(dst: [u8; 4], payload: &[u8]) -> Vec<u8> {
        let mut pkt = vec![0u8; 20 + payload.len()];
        pkt[0] = 0x45;
        let total = pkt.len() as u16;
        pkt[2..4].copy_from_slice(&total.to_be_bytes());
        pkt[12..16].copy_from_slice(&[10, 254, 0, 1]);
        pkt[16..20].copy_from_slice(&dst);
        pkt[20..].copy_from_slice(payload);
        pkt
    }

    #[test]
    fn parses_subnet_and_routes_ipv4() {
        let prefix = OobConfig::parse_subnet("10.254.0").unwrap();
        assert_eq!(prefix, [10, 254, 0]);
        assert!(OobConfig::parse_subnet("10.254").is_err());
        assert!(OobConfig::parse_subnet("10.254.0.1").is_err());
        assert!(OobConfig::parse_subnet("10.256.0").is_err());

        assert_eq!(
            route_ipv4_packet(&ipv4_packet([10, 254, 0, 2], b"hi"), prefix, 0),
            Some(OobDest::Node(1))
        );
        assert_eq!(
            route_ipv4_packet(&ipv4_packet([10, 254, 0, 1], b"self"), prefix, 0),
            None
        );
        assert_eq!(
            route_ipv4_packet(&ipv4_packet([10, 254, 0, 255], b"bc"), prefix, 0),
            Some(OobDest::Broadcast)
        );
        assert_eq!(
            route_ipv4_packet(&ipv4_packet([192, 168, 1, 2], b"other"), prefix, 0),
            None
        );
        assert_eq!(route_ipv4_packet(&[0x60; 40], prefix, 0), None);
    }

    #[test]
    fn datagram_oob_round_trip() {
        let (mut dev, peer) = DatagramOobDevice::pair().unwrap();
        let pkt = ipv4_packet([10, 254, 0, 2], b"oob-hello");
        assert!(peer.send_packet(&pkt).is_ok());
        let mut buf = [0u8; 256];
        assert_eq!(dev.try_read_packet(&mut buf).unwrap(), Some(pkt.len()));
        assert_eq!(&buf[..pkt.len()], pkt.as_slice());
        assert!(dev.try_write_packet(&pkt).unwrap());
        assert_eq!(peer.recv_packet(&mut buf).unwrap(), Some(pkt.len()));
    }

    #[test]
    fn service_forwards_oob_packets_and_drops_unknown_peers() {
        use crate::{
            ChecksumMode, Fabric, Service,
            config::{Cluster, Link, Node},
            ipc::{Server, Welcome},
        };
        use std::{
            os::unix::net::UnixStream,
            time::{Duration, Instant, SystemTime, UNIX_EPOCH},
        };
        use usb4_stream_hal::{LinkCapabilities, TransportKind, stream::StreamLink};

        let tmp = std::env::temp_dir().join(format!(
            "u4rd-oob-svc-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&tmp).unwrap();
        let cluster = Cluster {
            epoch: 11,
            nodes: vec![
                Node {
                    id: 0,
                    name: "n0".into(),
                },
                Node {
                    id: 1,
                    name: "n1".into(),
                },
            ],
            links: vec![Link {
                id: "l0".into(),
                a: 0,
                b: 1,
                endpoint_a: "e0".into(),
                endpoint_b: "e1".into(),
                controller_a: "c0".into(),
                controller_b: "c1".into(),
                speed_mbps: 40_000,
            }],
            queue_depth: 16,
            timeout_ms: 2000,
        };
        let (sa, sb) = UnixStream::pair().unwrap();
        sa.set_nonblocking(true).unwrap();
        sb.set_nonblocking(true).unwrap();
        let caps = |peer| LinkCapabilities {
            peer,
            speed_mbps: 40_000,
            controller_group: 0,
            transport_kind: TransportKind::Emulated,
            kernel_copies: false,
            fixed_buffers: false,
            sqpoll: false,
            zero_copy_dma: false,
        };
        let f0 = Fabric::new(
            &cluster,
            0,
            vec![Box::new(StreamLink::new(Box::new(sa), caps(1)))],
        )
        .unwrap()
        .with_checksum_mode(ChecksumMode::HeaderOnly);
        let f1 = Fabric::new(
            &cluster,
            1,
            vec![Box::new(StreamLink::new(Box::new(sb), caps(0)))],
        )
        .unwrap()
        .with_checksum_mode(ChecksumMode::HeaderOnly);

        let srv0 = Server::bind(
            &tmp.join("n0.sock"),
            Welcome {
                node: 0,
                epoch: 11,
                digest: cluster.digest(),
                client: 0,
            },
        )
        .unwrap();
        let srv1 = Server::bind(
            &tmp.join("n1.sock"),
            Welcome {
                node: 1,
                epoch: 11,
                digest: cluster.digest(),
                client: 0,
            },
        )
        .unwrap();

        let (oob0, peer0) = DatagramOobDevice::pair().unwrap();
        let (oob1, peer1) = DatagramOobDevice::pair().unwrap();
        let mut s0 = Service::with_max_mr_bytes(f0, srv0, 2000, 1024 * 1024)
            .with_oob(Box::new(oob0), OobConfig::new(0, vec![1]));
        let mut s1 = Service::with_max_mr_bytes(f1, srv1, 2000, 1024 * 1024)
            .with_oob(Box::new(oob1), OobConfig::new(1, vec![0]));

        let unknown_pkt = ipv4_packet([10, 254, 0, 99], b"drop-me");
        peer0.send_packet(&unknown_pkt).unwrap();
        let valid_pkt = ipv4_packet([10, 254, 0, 2], b"pmix-bootstrap");
        peer0.send_packet(&valid_pkt).unwrap();

        let deadline = Instant::now() + Duration::from_secs(2);
        let mut buf = [0u8; 256];
        let mut got = None;
        while Instant::now() < deadline {
            let now = Instant::now();
            s0.tick(now, false, 0, false).unwrap();
            s1.tick(now, false, 0, false).unwrap();
            if let Some(n) = peer1.recv_packet(&mut buf).unwrap() {
                got = Some(buf[..n].to_vec());
                break;
            }
            std::thread::yield_now();
        }
        assert_eq!(got.as_deref(), Some(valid_pkt.as_slice()));
        let _ = std::fs::remove_dir_all(&tmp);
    }
}
