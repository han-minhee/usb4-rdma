//! Endpoint specification parsing and automatic best-path transport negotiation.
//!
//! Supported endpoint specs in `cluster.toml` or `--endpoint`:
//! - `auto://<host>[:<port>][?dev=<rdma_dev>]`: probes RDMA Verbs on both peers and
//!   upgrades to [`TransportKind::ThunderboltRdma`] when both sides support it, otherwise
//!   falls back seamlessly to [`TransportKind::Usb4Ip`].
//! - `rdma://<host>[:<port>][?dev=<rdma_dev>]`: requires RDMA Verbs after TCP bootstrap.
//! - `usb4-ip://<host>[:<port>]`: forces [`TransportKind::Usb4Ip`].
//! - Any filesystem path (e.g. `/sys/kernel/config/thunderbolt/stream/...`): Linux `USB4STREAM`.

use crate::{
    LinkCapabilities, StreamTransport,
    rdma_verbs::{RdmaPendingEndpoint, RdmaQpMetadata},
    usb4_ip,
};
use std::{
    io::{Read, Write},
    net::TcpStream,
    path::PathBuf,
    time::Duration,
};
use usb4_proto::{Error, Result};

const NEG_MAGIC: [u8; 4] = *b"U4NK";
const NEG_VERSION: u16 = 1;
const NEG_BYTES: usize = 64;
const COMMIT_OK: [u8; 4] = *b"U4OK";
const COMMIT_FB: [u8; 4] = *b"U4FB";

pub const CAP_TB_RDMA: u8 = 1 << 0;
pub const CAP_IB_RDMA: u8 = 1 << 1;
/// Peer supports paired express TCP sockets per USB4-IP lane (`U4LN` flag `0x80`).
pub const CAP_USB4_IP_EXPRESS: u8 = 1 << 2;

/// Explicit TCP bootstrap role override for URI-based links (helpful across firewalls).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LinkRole {
    Listen,
    Connect,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EndpointSpec {
    Usb4Stream(PathBuf),
    Auto {
        addr: String,
        rdma_dev: Option<String>,
        iface: Option<String>,
        role: Option<LinkRole>,
    },
    Rdma {
        addr: String,
        rdma_dev: Option<String>,
        iface: Option<String>,
        role: Option<LinkRole>,
    },
    Usb4Ip {
        addr: String,
        iface: Option<String>,
        role: Option<LinkRole>,
    },
}

#[derive(Default)]
struct EndpointQuery {
    rdma_dev: Option<String>,
    iface: Option<String>,
    role: Option<LinkRole>,
}

fn validate_iface_name(name: &str) -> Result<()> {
    if name.is_empty()
        || name.len() > 15
        || !name.is_ascii()
        || name == "."
        || name == ".."
        || name
            .bytes()
            .any(|b| b == 0 || b == b'/' || b == b'\\' || b.is_ascii_whitespace())
    {
        return Err(Error::Config(format!(
            "invalid network interface name '{name}' (expected 1..=15 ASCII chars)"
        )));
    }
    Ok(())
}

fn split_addr_and_query(rest: &str, allow_dev: bool) -> Result<(String, EndpointQuery)> {
    let (addr, query) = match rest.split_once('?') {
        Some((a, q)) => (a.trim(), Some(q.trim())),
        None => (rest.trim(), None),
    };
    if addr.is_empty() {
        return Err(Error::Config("empty endpoint host/address".into()));
    }
    let mut parsed = EndpointQuery::default();
    if let Some(q) = query {
        for pair in q.split('&').filter(|s| !s.is_empty()) {
            let Some((k, v)) = pair.split_once('=') else {
                return Err(Error::Config(format!(
                    "invalid endpoint query parameter '{pair}'"
                )));
            };
            let v = v.trim();
            if v.is_empty() {
                return Err(Error::Config(format!(
                    "empty value for endpoint query parameter '{k}'"
                )));
            }
            match k {
                "dev" if allow_dev => parsed.rdma_dev = Some(v.to_string()),
                "iface" => {
                    validate_iface_name(v)?;
                    parsed.iface = Some(v.to_string());
                }
                "role" => {
                    parsed.role = Some(match v.to_ascii_lowercase().as_str() {
                        "listen" | "server" => LinkRole::Listen,
                        "connect" | "client" => LinkRole::Connect,
                        _ => {
                            return Err(Error::Config(format!(
                                "invalid role '{v}' (expected listen or connect)"
                            )));
                        }
                    });
                }
                _ => {
                    return Err(Error::Config(format!(
                        "unsupported endpoint query parameter '{pair}'"
                    )));
                }
            }
        }
    }
    Ok((addr.to_string(), parsed))
}

/// Parse a link endpoint string into either a URI-based transport or a Linux ConfigFS path.
pub fn parse_endpoint(raw: &str) -> Result<EndpointSpec> {
    let s = raw.trim();
    if let Some(rest) = s.strip_prefix("auto://") {
        let (addr, q) = split_addr_and_query(rest, true)?;
        return Ok(EndpointSpec::Auto {
            addr,
            rdma_dev: q.rdma_dev,
            iface: q.iface,
            role: q.role,
        });
    }
    if let Some(rest) = s.strip_prefix("rdma://") {
        let (addr, q) = split_addr_and_query(rest, true)?;
        return Ok(EndpointSpec::Rdma {
            addr,
            rdma_dev: q.rdma_dev,
            iface: q.iface,
            role: q.role,
        });
    }
    if let Some(rest) = s.strip_prefix("usb4-ip://") {
        let (addr, q) = split_addr_and_query(rest, false)?;
        return Ok(EndpointSpec::Usb4Ip {
            addr,
            iface: q.iface,
            role: q.role,
        });
    }
    if s.is_empty() {
        return Err(Error::Config("empty endpoint".into()));
    }
    Ok(EndpointSpec::Usb4Stream(PathBuf::from(s)))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum NegotiateMode {
    Auto = 1,
    RdmaOnly = 2,
    Usb4IpOnly = 3,
}

impl NegotiateMode {
    fn from_u8(v: u8) -> Result<Self> {
        match v {
            1 => Ok(Self::Auto),
            2 => Ok(Self::RdmaOnly),
            3 => Ok(Self::Usb4IpOnly),
            _ => Err(Error::Protocol("invalid link negotiation mode")),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LinkNegotiation {
    pub mode: NegotiateMode,
    pub flags: u8,
    pub qpn: u32,
    pub psn: u32,
    pub lid: u16,
    pub mtu: u8,
    pub gid_index: u8,
    pub gid: [u8; 16],
    pub device_guid: u64,
    pub speed_mbps: u32,
    /// Requested USB4-IP parallel TCP lane count (`0` from legacy peers is treated as `1`).
    pub desired_lanes: u8,
    /// Optional receive-direction speed in Mbit/s (`0` from legacy peers means symmetric `speed_mbps`).
    pub rx_speed_mbps: u32,
}

impl LinkNegotiation {
    pub fn encode(self) -> [u8; NEG_BYTES] {
        let mut b = [0u8; NEG_BYTES];
        b[0..4].copy_from_slice(&NEG_MAGIC);
        b[4..6].copy_from_slice(&NEG_VERSION.to_le_bytes());
        b[6] = self.mode as u8;
        b[7] = self.flags;
        b[8..12].copy_from_slice(&self.qpn.to_le_bytes());
        b[12..16].copy_from_slice(&self.psn.to_le_bytes());
        b[16..18].copy_from_slice(&self.lid.to_le_bytes());
        b[18] = self.mtu;
        b[19] = self.gid_index;
        b[20..36].copy_from_slice(&self.gid);
        b[36..44].copy_from_slice(&self.device_guid.to_le_bytes());
        b[44..48].copy_from_slice(&self.speed_mbps.to_le_bytes());
        b[48] = self.desired_lanes;
        b[52..56].copy_from_slice(&self.rx_speed_mbps.to_le_bytes());
        b
    }

    pub fn decode(b: &[u8; NEG_BYTES]) -> Result<Self> {
        if b[0..4] != NEG_MAGIC {
            return Err(Error::Protocol("invalid link negotiation magic"));
        }
        let version = u16::from_le_bytes([b[4], b[5]]);
        if version != NEG_VERSION {
            return Err(Error::Protocol("unsupported link negotiation version"));
        }
        let mut gid = [0u8; 16];
        gid.copy_from_slice(&b[20..36]);
        Ok(Self {
            mode: NegotiateMode::from_u8(b[6])?,
            flags: b[7],
            qpn: u32::from_le_bytes([b[8], b[9], b[10], b[11]]),
            psn: u32::from_le_bytes([b[12], b[13], b[14], b[15]]),
            lid: u16::from_le_bytes([b[16], b[17]]),
            mtu: b[18],
            gid_index: b[19],
            gid,
            device_guid: u64::from_le_bytes([
                b[36], b[37], b[38], b[39], b[40], b[41], b[42], b[43],
            ]),
            speed_mbps: u32::from_le_bytes([b[44], b[45], b[46], b[47]]),
            desired_lanes: b[48],
            rx_speed_mbps: u32::from_le_bytes([b[52], b[53], b[54], b[55]]),
        })
    }

    pub fn to_metadata(self) -> RdmaQpMetadata {
        RdmaQpMetadata {
            qpn: self.qpn,
            psn: self.psn,
            lid: self.lid,
            mtu: self.mtu,
            gid_index: self.gid_index,
            gid: self.gid,
            guid: self.device_guid,
            is_thunderbolt: (self.flags & CAP_TB_RDMA) != 0,
            speed_mbps: self.speed_mbps,
        }
    }
}

/// Outcome of `U4NK` negotiation over the bootstrap TCP connection.
pub enum NegotiatedTransport {
    Rdma(Box<crate::rdma_verbs::RdmaVerbsLink>),
    Usb4Ip {
        stream: TcpStream,
        caps: LinkCapabilities,
        agreed_lanes: usize,
        express: bool,
    },
}

/// Negotiate RDMA Verbs vs USB4-IP, multi-lane TCP count (`1..=8`), and optional express sockets.
#[allow(clippy::too_many_arguments)]
pub fn negotiate_over_tcp_ex(
    mut stream: TcpStream,
    mode: NegotiateMode,
    rdma_dev: Option<&str>,
    desired_lanes: usize,
    allow_express: bool,
    mut caps: LinkCapabilities,
    rx_cap: usize,
    timeout: Duration,
) -> Result<NegotiatedTransport> {
    let clamped_lanes = desired_lanes.clamp(1, 8) as u8;
    let express_flag = if allow_express {
        CAP_USB4_IP_EXPRESS
    } else {
        0
    };
    let local_ip = stream.local_addr().ok().map(|a| a.ip());
    let pending = match mode {
        NegotiateMode::Usb4IpOnly => None,
        NegotiateMode::RdmaOnly => Some(RdmaPendingEndpoint::prepare_for_local_ip(
            rdma_dev, local_ip, true,
        )?),
        NegotiateMode::Auto => {
            RdmaPendingEndpoint::prepare_for_local_ip(rdma_dev, local_ip, true).ok()
        }
    };

    let local_neg = match &pending {
        Some(p) => {
            let m = p.local_metadata();
            LinkNegotiation {
                mode,
                flags: if m.is_thunderbolt {
                    CAP_TB_RDMA
                } else {
                    CAP_IB_RDMA
                } | express_flag,
                qpn: m.qpn,
                psn: m.psn,
                lid: m.lid,
                mtu: m.mtu,
                gid_index: m.gid_index,
                gid: m.gid,
                device_guid: m.guid,
                speed_mbps: m.speed_mbps,
                desired_lanes: clamped_lanes,
                rx_speed_mbps: m.speed_mbps,
            }
        }
        None => LinkNegotiation {
            mode,
            flags: express_flag,
            qpn: 0,
            psn: 0,
            lid: 0,
            mtu: 0,
            gid_index: 0,
            gid: [0; 16],
            device_guid: 0,
            speed_mbps: caps.tx_speed_mbps(),
            desired_lanes: clamped_lanes,
            rx_speed_mbps: caps.effective_rx_speed_mbps(),
        },
    };

    let deadline = std::time::Instant::now() + timeout;
    let remaining = || -> Result<Duration> {
        let rem = deadline.saturating_duration_since(std::time::Instant::now());
        if rem.is_zero() {
            return Err(Error::Timeout);
        }
        Ok(rem)
    };

    stream.set_nonblocking(false)?;
    stream.set_read_timeout(Some(remaining()?))?;
    stream.set_write_timeout(Some(remaining()?))?;
    stream.set_nodelay(true)?;

    let out_bytes = local_neg.encode();
    stream.write_all(&out_bytes)?;
    stream.flush()?;

    let mut in_bytes = [0u8; NEG_BYTES];
    stream.set_read_timeout(Some(remaining()?))?;
    stream.read_exact(&mut in_bytes)?;
    let peer_neg = LinkNegotiation::decode(&in_bytes)?;

    let same_rdma = (local_neg.flags & peer_neg.flags & (CAP_TB_RDMA | CAP_IB_RDMA)) != 0;
    let explicit_cross_rdma = (rdma_dev.is_some()
        || mode == NegotiateMode::RdmaOnly
        || peer_neg.mode == NegotiateMode::RdmaOnly)
        && (local_neg.flags & (CAP_TB_RDMA | CAP_IB_RDMA)) != 0
        && (peer_neg.flags & (CAP_TB_RDMA | CAP_IB_RDMA)) != 0;
    let compatible_rdma = (same_rdma || explicit_cross_rdma)
        && mode != NegotiateMode::Usb4IpOnly
        && peer_neg.mode != NegotiateMode::Usb4IpOnly;

    if compatible_rdma && let Some(p) = pending {
        let local_rdma = p.connect(&peer_neg.to_metadata(), caps, rx_cap);
        let commit_out = if local_rdma.is_ok() {
            COMMIT_OK
        } else {
            COMMIT_FB
        };
        stream.set_write_timeout(Some(remaining()?))?;
        stream.write_all(&commit_out)?;
        stream.flush()?;
        let mut commit_in = [0u8; 4];
        stream.set_read_timeout(Some(remaining()?))?;
        stream.read_exact(&mut commit_in)?;
        if commit_in != COMMIT_OK && commit_in != COMMIT_FB {
            return Err(Error::Protocol("invalid RDMA negotiation commit token"));
        }
        if let Ok(link) = local_rdma
            && commit_in == COMMIT_OK
        {
            drop(stream);
            return Ok(NegotiatedTransport::Rdma(Box::new(link)));
        }
        if mode == NegotiateMode::RdmaOnly {
            return Err(Error::Config(
                "RDMA QP transition failed on local or remote peer".into(),
            ));
        }
    } else {
        drop(pending);
        if mode == NegotiateMode::RdmaOnly {
            return Err(Error::Config(
                "peer does not support compatible RDMA verbs transport".into(),
            ));
        }
    }

    let _ = stream.set_read_timeout(None);
    let _ = stream.set_write_timeout(None);
    usb4_ip::configure_tcp_socket(&stream)?;
    let peer_lanes = if peer_neg.desired_lanes == 0 {
        1
    } else {
        peer_neg.desired_lanes.clamp(1, 8)
    };
    let agreed_lanes = usize::from(clamped_lanes.min(peer_lanes)).max(1);
    let express = allow_express && (local_neg.flags & peer_neg.flags & CAP_USB4_IP_EXPRESS) != 0;
    caps.transport_kind = crate::TransportKind::Usb4Ip;
    caps.kernel_copies = true;
    caps.fixed_buffers = false;
    caps.sqpoll = false;
    caps.zero_copy_dma = false;
    let min_nonzero = |a: u32, b: u32| match (a, b) {
        (0, x) | (x, 0) => x,
        (x, y) => x.min(y),
    };
    let peer_tx = peer_neg.speed_mbps;
    let peer_rx = if peer_neg.rx_speed_mbps > 0 {
        peer_neg.rx_speed_mbps
    } else {
        peer_neg.speed_mbps
    };
    caps.speed_mbps = min_nonzero(caps.tx_speed_mbps(), peer_rx);
    caps.rx_speed_mbps = min_nonzero(caps.effective_rx_speed_mbps(), peer_tx);
    Ok(NegotiatedTransport::Usb4Ip {
        stream,
        caps,
        agreed_lanes,
        express,
    })
}

/// Exchange `U4NK` capabilities over `stream` and return the highest-priority compatible transport.
pub fn negotiate_over_tcp(
    stream: TcpStream,
    mode: NegotiateMode,
    rdma_dev: Option<&str>,
    caps: LinkCapabilities,
    rx_cap: usize,
    timeout: Duration,
) -> Result<Box<dyn StreamTransport>> {
    match negotiate_over_tcp_ex(stream, mode, rdma_dev, 1, false, caps, rx_cap, timeout)? {
        NegotiatedTransport::Rdma(link) => Ok(link),
        NegotiatedTransport::Usb4Ip { stream, caps, .. } => {
            Ok(Box::new(usb4_ip::open_link(stream, caps, rx_cap)?))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::TransportKind;
    use std::net::TcpListener;

    #[test]
    fn parses_endpoint_uris_and_legacy_paths() {
        assert_eq!(
            parse_endpoint("auto://169.254.1.2:19400?dev=rdma_en1&iface=en1&role=connect").unwrap(),
            EndpointSpec::Auto {
                addr: "169.254.1.2:19400".into(),
                rdma_dev: Some("rdma_en1".into()),
                iface: Some("en1".into()),
                role: Some(LinkRole::Connect),
            }
        );
        assert_eq!(
            parse_endpoint("rdma://[fe80::1%en1]:19400?role=listen").unwrap(),
            EndpointSpec::Rdma {
                addr: "[fe80::1%en1]:19400".into(),
                rdma_dev: None,
                iface: None,
                role: Some(LinkRole::Listen),
            }
        );
        assert_eq!(
            parse_endpoint("usb4-ip://169.254.1.2:19400?iface=thunderbolt0").unwrap(),
            EndpointSpec::Usb4Ip {
                addr: "169.254.1.2:19400".into(),
                iface: Some("thunderbolt0".into()),
                role: None,
            }
        );
        assert!(parse_endpoint("usb4-ip://169.254.1.2:19400?dev=rdma_en1").is_err());
        assert!(parse_endpoint("usb4-ip://169.254.1.2:19400?iface=bad/name").is_err());
        assert!(parse_endpoint("usb4-ip://169.254.1.2:19400?role=invalid").is_err());
        assert!(
            parse_endpoint("tcp://10.0.0.1").is_err()
                || matches!(
                    parse_endpoint("tcp://10.0.0.1"),
                    Ok(EndpointSpec::Usb4Stream(_))
                )
        );
        assert_eq!(
            parse_endpoint("/sys/kernel/config/thunderbolt/stream/0-1.0/u4rd").unwrap(),
            EndpointSpec::Usb4Stream(PathBuf::from(
                "/sys/kernel/config/thunderbolt/stream/0-1.0/u4rd"
            ))
        );
        assert!(parse_endpoint("auto://?dev=x").is_err());
        assert!(parse_endpoint("auto://127.0.0.1:1?foo=bar").is_err());
    }

    #[test]
    fn negotiation_frame_round_trip() {
        let orig = LinkNegotiation {
            mode: NegotiateMode::Auto,
            flags: CAP_TB_RDMA,
            qpn: 0x1234,
            psn: 0x5678,
            lid: 9,
            mtu: 5,
            gid_index: 1,
            gid: [0xAB; 16],
            device_guid: 0xDEAD_BEEF_CAFE_BABE,
            speed_mbps: 120_000,
            desired_lanes: 4,
            rx_speed_mbps: 40_000,
        };
        let encoded = orig.encode();
        let decoded = LinkNegotiation::decode(&encoded).unwrap();
        assert_eq!(decoded, orig);
        let mut legacy = encoded;
        legacy[48] = 0;
        legacy[52..56].fill(0);
        let leg = LinkNegotiation::decode(&legacy).unwrap();
        assert_eq!(leg.desired_lanes, 0);
        assert_eq!(leg.rx_speed_mbps, 0);
    }

    #[test]
    fn negotiate_over_tcp_ex_agrees_min_lanes_and_express() {
        let caps = |peer, tx_mbps, rx_mbps| LinkCapabilities {
            peer,
            speed_mbps: tx_mbps,
            rx_speed_mbps: rx_mbps,
            controller_group: 0,
            transport_kind: TransportKind::Usb4Ip,
            kernel_copies: true,
            fixed_buffers: false,
            sqpoll: false,
            zero_copy_dma: false,
        };
        for (srv_expr, cli_expr, expect_expr) in [
            (true, true, true),
            (true, false, false),
            (false, true, false),
            (false, false, false),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let srv = std::thread::spawn(move || {
                let (s, _) = listener.accept().unwrap();
                negotiate_over_tcp_ex(
                    s,
                    NegotiateMode::Usb4IpOnly,
                    None,
                    2,
                    srv_expr,
                    caps(0, 40_000, 120_000),
                    16,
                    Duration::from_secs(3),
                )
                .unwrap()
            });
            let cli_s = TcpStream::connect(addr).unwrap();
            let cli = negotiate_over_tcp_ex(
                cli_s,
                NegotiateMode::Usb4IpOnly,
                None,
                4,
                cli_expr,
                caps(1, 120_000, 40_000),
                16,
                Duration::from_secs(3),
            )
            .unwrap();
            let srv = srv.join().unwrap();
            match (cli, srv) {
                (
                    NegotiatedTransport::Usb4Ip {
                        agreed_lanes: cl,
                        express: ce,
                        caps: ccaps,
                        ..
                    },
                    NegotiatedTransport::Usb4Ip {
                        agreed_lanes: sl,
                        express: se,
                        caps: scaps,
                        ..
                    },
                ) => {
                    assert_eq!(cl, 2);
                    assert_eq!(sl, 2);
                    assert_eq!(ce, expect_expr);
                    assert_eq!(se, expect_expr);
                    assert_eq!(ccaps.tx_speed_mbps(), 120_000);
                    assert_eq!(ccaps.effective_rx_speed_mbps(), 40_000);
                    assert_eq!(scaps.tx_speed_mbps(), 40_000);
                    assert_eq!(scaps.effective_rx_speed_mbps(), 120_000);
                }
                _ => panic!("expected Usb4Ip negotiated transport"),
            }
        }
    }

    #[test]
    fn auto_negotiation_falls_back_cleanly_to_usb4_ip_and_rejects_rdma_only() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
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

        // 1. Auto <-> Usb4IpOnly falls back to Usb4Ip cleanly even if one side could probe RDMA.
        let srv = std::thread::spawn(move || {
            let (s, _) = listener.accept().unwrap();
            negotiate_over_tcp(
                s,
                NegotiateMode::Usb4IpOnly,
                None,
                caps(0),
                16,
                Duration::from_secs(3),
            )
            .unwrap()
        });
        let cli_s = TcpStream::connect(addr).unwrap();
        let cli_link = negotiate_over_tcp(
            cli_s,
            NegotiateMode::Auto,
            None,
            caps(1),
            16,
            Duration::from_secs(3),
        )
        .unwrap();
        let srv_link = srv.join().unwrap();
        assert_eq!(
            cli_link.capabilities().transport_kind,
            TransportKind::Usb4Ip
        );
        assert_eq!(
            srv_link.capabilities().transport_kind,
            TransportKind::Usb4Ip
        );

        // 2. RdmaOnly fails with explicit error when peer is Usb4IpOnly (or lacks RDMA).
        let listener2 = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr2 = listener2.local_addr().unwrap();
        let srv2 = std::thread::spawn(move || {
            let (s, _) = listener2.accept().unwrap();
            let _ = negotiate_over_tcp(
                s,
                NegotiateMode::Usb4IpOnly,
                None,
                caps(0),
                16,
                Duration::from_secs(3),
            );
        });
        let cli_s2 = TcpStream::connect(addr2).unwrap();
        let res = negotiate_over_tcp(
            cli_s2,
            NegotiateMode::RdmaOnly,
            None,
            caps(1),
            16,
            Duration::from_secs(3),
        );
        assert!(res.is_err());
        let _ = srv2.join();
    }
}
