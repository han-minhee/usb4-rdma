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

mod negotiate;
#[cfg(test)]
mod tests;

pub use negotiate::{NegotiatedTransport, negotiate_over_tcp, negotiate_over_tcp_ex};

pub(super) const NEG_MAGIC: [u8; 4] = *b"U4NK";
pub(super) const NEG_VERSION: u16 = 1;
pub(super) const NEG_BYTES: usize = 64;
pub(super) const COMMIT_OK: [u8; 4] = *b"U4OK";
pub(super) const COMMIT_FB: [u8; 4] = *b"U4FB";

pub const CAP_TB_RDMA: u8 = 1 << 0;
pub const CAP_IB_RDMA: u8 = 1 << 1;
/// Peer supports paired express TCP sockets per USB4-IP lane (`U4LN` flag `0x80`).
pub const CAP_USB4_IP_EXPRESS: u8 = 1 << 2;
/// Peer supports Windows 11 `windows-usb4-rdma` NDv2 (`ndprov.dll`).
pub const CAP_WINDOWS_ND2: u8 = 1 << 3;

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
    Nd2 {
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
    if let Some(rest) = s.strip_prefix("nd2://") {
        let (addr, q) = split_addr_and_query(rest, false)?;
        return Ok(EndpointSpec::Nd2 {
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
    Nd2Only = 4,
}

impl NegotiateMode {
    pub(super) fn from_u8(v: u8) -> Result<Self> {
        match v {
            1 => Ok(Self::Auto),
            2 => Ok(Self::RdmaOnly),
            3 => Ok(Self::Usb4IpOnly),
            4 => Ok(Self::Nd2Only),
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
