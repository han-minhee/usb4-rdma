//! Portable endpoint parser and out-of-band QP bootstrap frame codec for macOS
//! RDMA over Thunderbolt (`librdma.dylib`, Apple Technical Note TN3205).

use std::net::SocketAddr;
use usb4_proto::{Error, Result};

const OOB_MAGIC: [u8; 4] = *b"U4TB";
const OOB_VERSION: u16 = 1;
pub const OOB_QP_INFO_BYTES: usize = 36;

/// Parsed macOS Thunderbolt RDMA link endpoint (`<rdma_device>@<ip>:<port>`, e.g. `rdma_en2@169.254.1.1:4791`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TbRdmaEndpoint {
    pub device: String,
    pub oob_addr: SocketAddr,
}

impl TbRdmaEndpoint {
    pub fn parse(spec: &str) -> Result<Self> {
        let trimmed = spec.trim();
        let (device, addr_str) = trimmed.split_once('@').ok_or_else(|| {
            Error::Config(format!(
                "invalid macOS TB RDMA endpoint {spec:?}: expected <device>@<ip>:<port>"
            ))
        })?;
        if device.is_empty()
            || !device
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            return Err(Error::Config(format!(
                "invalid macOS RDMA device name {device:?} in {spec:?}"
            )));
        }
        let oob_addr: SocketAddr = addr_str.parse().map_err(|_| {
            Error::Config(format!(
                "invalid OOB socket address {addr_str:?} in {spec:?}"
            ))
        })?;
        if oob_addr.port() == 0 {
            return Err(Error::Config(format!(
                "macOS TB RDMA endpoint {spec:?} requires a nonzero OOB port"
            )));
        }
        Ok(Self {
            device: device.to_string(),
            oob_addr,
        })
    }
}

/// Fixed 36-byte little-endian Queue Pair metadata exchanged over TCP before transitioning
/// `IBV_QPS_INIT -> IBV_QPS_RTR -> IBV_QPS_RTS`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OobQpInfo {
    pub mtu: u16,
    pub qpn: u32,
    pub psn: u32,
    pub lid: u16,
    pub gid_index: u8,
    pub qp_type: u8,
    pub gid: [u8; 16],
}

impl OobQpInfo {
    pub fn encode(&self) -> [u8; OOB_QP_INFO_BYTES] {
        let mut out = [0u8; OOB_QP_INFO_BYTES];
        out[0..4].copy_from_slice(&OOB_MAGIC);
        out[4..6].copy_from_slice(&OOB_VERSION.to_le_bytes());
        out[6..8].copy_from_slice(&self.mtu.to_le_bytes());
        out[8..12].copy_from_slice(&self.qpn.to_le_bytes());
        out[12..16].copy_from_slice(&self.psn.to_le_bytes());
        out[16..18].copy_from_slice(&self.lid.to_le_bytes());
        out[18] = self.gid_index;
        out[19] = self.qp_type;
        out[20..36].copy_from_slice(&self.gid);
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() != OOB_QP_INFO_BYTES {
            return Err(Error::Protocol("macOS OOB QP info length"));
        }
        if bytes[0..4] != OOB_MAGIC {
            return Err(Error::Protocol("macOS OOB QP info magic"));
        }
        let version = u16::from_le_bytes([bytes[4], bytes[5]]);
        if version != OOB_VERSION {
            return Err(Error::Protocol("macOS OOB QP info version"));
        }
        let mtu = u16::from_le_bytes([bytes[6], bytes[7]]);
        let qpn = u32::from_le_bytes(bytes[8..12].try_into().expect("4 bytes"));
        let psn = u32::from_le_bytes(bytes[12..16].try_into().expect("4 bytes"));
        let lid = u16::from_le_bytes([bytes[16], bytes[17]]);
        let gid_index = bytes[18];
        let qp_type = bytes[19];
        let mut gid = [0u8; 16];
        gid.copy_from_slice(&bytes[20..36]);
        Ok(Self {
            mtu,
            qpn,
            psn,
            lid,
            gid_index,
            qp_type,
            gid,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endpoint_parse_valid_and_invalid() {
        let ep = TbRdmaEndpoint::parse("rdma_en2@169.254.1.1:4791").unwrap();
        assert_eq!(ep.device, "rdma_en2");
        assert_eq!(ep.oob_addr, "169.254.1.1:4791".parse().unwrap());

        let v6 = TbRdmaEndpoint::parse("rdma_en3@[fe80::1]:4791").unwrap();
        assert_eq!(v6.device, "rdma_en3");
        assert!(v6.oob_addr.is_ipv6());

        assert!(TbRdmaEndpoint::parse("rdma_en2").is_err());
        assert!(TbRdmaEndpoint::parse("@169.254.1.1:4791").is_err());
        assert!(TbRdmaEndpoint::parse("rdma/en2@169.254.1.1:4791").is_err());
        assert!(TbRdmaEndpoint::parse("rdma_en2@169.254.1.1:0").is_err());
        assert!(TbRdmaEndpoint::parse("rdma_en2@169.254.1.1").is_err());
    }

    #[test]
    fn oob_qp_info_roundtrip_and_rejection() {
        let info = OobQpInfo {
            mtu: 3,
            qpn: 0x0012_3456,
            psn: 7,
            lid: 1,
            gid_index: 1,
            qp_type: 3,
            gid: [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff, 169, 254, 1, 1],
        };
        let encoded = info.encode();
        assert_eq!(encoded.len(), OOB_QP_INFO_BYTES);
        assert_eq!(OobQpInfo::decode(&encoded).unwrap(), info);

        let mut bad_magic = encoded;
        bad_magic[0] = b'X';
        assert!(OobQpInfo::decode(&bad_magic).is_err());

        let mut bad_ver = encoded;
        bad_ver[4] = 9;
        assert!(OobQpInfo::decode(&bad_ver).is_err());

        assert!(OobQpInfo::decode(&encoded[..10]).is_err());
    }
}
