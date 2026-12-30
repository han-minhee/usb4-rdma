use crate::{Error, NodeId, Result};
#[cfg(test)]
use zerocopy::{FromBytes, IntoBytes};

mod packet;
mod wire;
use wire::*;
#[cfg(test)]
mod tests;

pub use packet::{Packet, PacketPool};
pub use wire::decode_header;
pub(crate) use wire::decode_header_with_len;

pub const CHUNK: usize = 64 * 1024;

pub const HEADER: usize = 104;

pub const MAX_FRAME: usize = HEADER + CHUNK;

pub const COMPACT_SHORT_HEADER: usize = 32;

pub const COMPACT_RDMA_HEADER: usize = 48;

pub const COMPACT_RDMA_IMM_HEADER: usize = 56;

pub const MIN_HEADER: usize = COMPACT_SHORT_HEADER;

pub const VERSION: u16 = 2;

pub const MAGIC: [u8; 4] = *b"U4RD";

pub const COMPACT_SHORT_MAGIC: [u8; 3] = *b"U4C";

pub const COMPACT_RDMA_MAGIC: [u8; 3] = *b"U4W";

pub const COMPACT_RDMA_IMM_MAGIC: [u8; 3] = *b"U4I";

pub const FLAG_DIRECT: u32 = 1 << 31;

pub const FLAG_PATH_SHIFT: u32 = 29;

pub const FLAG_PATH_MASK: u32 = 0b11 << FLAG_PATH_SHIFT;

pub const FLAG_VC_SHIFT: u32 = 26;

pub const FLAG_VC_MASK: u32 = 0b111 << FLAG_VC_SHIFT;

pub const FLAG_ROUTING_MASK: u32 = FLAG_DIRECT | FLAG_PATH_MASK | FLAG_VC_MASK;

pub const FLAG_HEADER_CRC: u32 = 1 << 25;

pub const TRANSPORT_FLAGS: u32 = FLAG_ROUTING_MASK | FLAG_HEADER_CRC;

const COMPACT_TRANSPORT_FLAGS: u32 = FLAG_DIRECT | FLAG_HEADER_CRC;

pub const FLAG_WITH_IMM: u32 = 1 << 0;

pub const FLAG_EAGER: u32 = 1 << 1;

pub const EAGER_INLINE_MAX: usize = 32 * 1024;

pub const DEFAULT_HOPS: u32 = 64;

pub const MAX_HOPS: u32 = 255;

pub const MAX_ROUTE_PATHS: usize = 4;

pub const MAX_TRANSIT_VCS: usize = 7;

pub const MAX_VCS: usize = 1 + MAX_TRANSIT_VCS;

const COMPACT_RTS_AUX: u64 = 1024 * 1024;

const COMPACT_FLAG_WITH_IMM: u8 = 1 << 0;

const COMPACT_FLAG_EAGER: u8 = 1 << 1;

const COMPACT_FLAG_HEADER_CRC: u8 = 1 << 2;

const COMPACT_FLAG_CREDIT_CLASS1: u8 = 1 << 3;

const COMPACT_FLAG_AUX_EQ_TOTAL: u8 = 1 << 4;

const COMPACT_FLAG_DIRECT: u8 = 1 << 7;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
#[repr(u16)]
pub enum Kind {
    Hello = 1,
    Open = 2,
    OpenAck = 3,
    Rts = 4,
    Grant = 5,
    Data = 6,
    Ack = 7,
    Credit = 8,
    Close = 9,
    Error = 10,
    HelloAck = 11,
    Ping = 12,
    Pong = 13,
    RdmaWrite = 14,
    RdmaWriteAck = 15,
    RdmaReadReq = 16,
    RdmaReadResp = 17,
    OobPacket = 18,
}

impl Kind {
    /// True for payload-carrying data-plane frames subject to hop credits and bonding.
    pub const fn is_data_plane(self) -> bool {
        matches!(self, Self::Data | Self::RdmaWrite | Self::RdmaReadResp)
    }

    pub const fn may_have_payload(self) -> bool {
        matches!(
            self,
            Self::Rts
                | Self::Data
                | Self::RdmaWrite
                | Self::RdmaReadResp
                | Self::Hello
                | Self::HelloAck
                | Self::OobPacket
        )
    }
}

impl TryFrom<u16> for Kind {
    type Error = Error;

    fn try_from(v: u16) -> Result<Self> {
        Ok(match v {
            1 => Self::Hello,
            2 => Self::Open,
            3 => Self::OpenAck,
            4 => Self::Rts,
            5 => Self::Grant,
            6 => Self::Data,
            7 => Self::Ack,
            8 => Self::Credit,
            9 => Self::Close,
            10 => Self::Error,
            11 => Self::HelloAck,
            12 => Self::Ping,
            13 => Self::Pong,
            14 => Self::RdmaWrite,
            15 => Self::RdmaWriteAck,
            16 => Self::RdmaReadReq,
            17 => Self::RdmaReadResp,
            18 => Self::OobPacket,
            _ => return Err(Error::Protocol("unknown frame kind")),
        })
    }
}

/// 104-byte little-endian `U4RD` v2 frame header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameHeader {
    pub kind: Kind,
    pub length: u32,
    pub flags: u32,
    pub source: NodeId,
    pub destination: NodeId,
    pub hops: u32,
    pub tag_or_imm: u64,
    pub epoch: u64,
    pub connection: u64,
    pub request: u64,
    pub offset: u64,
    pub total: u64,
    pub rkey: u64,
    pub remote_offset: u64,
    pub aux: u64,
}

impl FrameHeader {
    /// True for frames whose payload contributes to RDMA data payload byte counters.
    pub const fn counts_data_bytes(&self) -> bool {
        self.kind.is_data_plane()
            || (matches!(self.kind, Kind::Rts) && (self.flags & FLAG_EAGER) != 0)
    }

    pub const fn route_path(&self) -> usize {
        ((self.flags & FLAG_PATH_MASK) >> FLAG_PATH_SHIFT) as usize
    }

    pub const fn virtual_channel(&self) -> usize {
        if (self.flags & FLAG_DIRECT) != 0 {
            0
        } else {
            1 + (((self.flags & FLAG_VC_MASK) >> FLAG_VC_SHIFT) as usize)
        }
    }

    pub fn set_routing(&mut self, vc: usize, path_id: usize) {
        self.flags &= !FLAG_ROUTING_MASK;
        if vc == 0 {
            self.flags |= FLAG_DIRECT;
        } else {
            debug_assert!(vc <= MAX_TRANSIT_VCS);
            debug_assert!(path_id < MAX_ROUTE_PATHS);
            let path_bits = ((path_id as u32) & 0b11) << FLAG_PATH_SHIFT;
            let vc_bits = (((vc - 1) as u32) & 0b111) << FLAG_VC_SHIFT;
            self.flags |= path_bits | vc_bits;
        }
    }

    pub fn control(kind: Kind, source: NodeId, destination: NodeId, epoch: u64) -> Self {
        Self {
            kind,
            length: 0,
            flags: 0,
            source,
            destination,
            hops: DEFAULT_HOPS,
            tag_or_imm: 0,
            epoch,
            connection: 0,
            request: 0,
            offset: 0,
            total: 0,
            rkey: 0,
            remote_offset: 0,
            aux: 0,
        }
    }

    pub fn validate(&self) -> Result<()> {
        if self.hops == 0 || self.hops > MAX_HOPS {
            return Err(Error::Protocol("hop limit"));
        }
        if (self.flags & FLAG_DIRECT) != 0 && (self.flags & (FLAG_PATH_MASK | FLAG_VC_MASK)) != 0 {
            return Err(Error::Protocol("invalid direct routing flags"));
        }
        if self.virtual_channel() >= MAX_VCS {
            return Err(Error::Protocol("invalid virtual channel"));
        }
        if self.kind == Kind::Credit {
            let credit_vc = (self.flags & !TRANSPORT_FLAGS) as usize;
            if credit_vc >= MAX_VCS {
                return Err(Error::Protocol("invalid virtual channel"));
            }
        }
        if self.length as usize > CHUNK {
            return Err(Error::Protocol("payload length"));
        }
        if self.kind.is_data_plane()
            && self
                .offset
                .checked_add(self.length as u64)
                .is_none_or(|end| end > self.total)
        {
            return Err(Error::Protocol("payload range"));
        }
        if matches!(
            self.kind,
            Kind::RdmaWrite | Kind::RdmaReadReq | Kind::RdmaReadResp
        ) && self.remote_offset.checked_add(self.total).is_none()
        {
            return Err(Error::Protocol("remote offset overflow"));
        }
        if !self.kind.may_have_payload() && self.length != 0 {
            return Err(Error::Protocol("control payload"));
        }
        if self.kind == Kind::Rts {
            if (self.flags & FLAG_EAGER) != 0 {
                if self.length as usize > EAGER_INLINE_MAX || self.length as u64 != self.total {
                    return Err(Error::Protocol("eager rts length"));
                }
            } else if self.length != 0 {
                return Err(Error::Protocol("control payload"));
            }
        }
        if self.kind == Kind::OobPacket && self.total != 0 {
            return Err(Error::Protocol("oob total"));
        }
        Ok(())
    }

    /// Encoded wire header length (`32`, `48`, `56`, or `104` bytes).
    pub fn wire_header_len(&self) -> usize {
        classify_wire_format(self).header_len()
    }

    /// Total encoded wire frame length (`wire_header_len() + length`).
    pub fn wire_len(&self) -> usize {
        self.wire_header_len() + self.length as usize
    }
}

pub(crate) fn verify_crc_with(
    bytes: &[u8],
    hdr_len: usize,
    crc_offset: usize,
    header_only: bool,
) -> Result<()> {
    let end = if header_only { hdr_len } else { bytes.len() };
    if bytes.len() < end || crc_offset + 4 > hdr_len {
        return Err(Error::Protocol("frame length"));
    }
    let mut crc = crc32fast::Hasher::new();
    crc.update(&bytes[..crc_offset]);
    crc.update(&[0; 4]);
    crc.update(&bytes[crc_offset + 4..end]);
    if crc.finalize().to_le_bytes() != bytes[crc_offset..crc_offset + 4] {
        return Err(Error::Protocol("checksum"));
    }
    Ok(())
}

/// Inspect the 4-byte wire magic prefix and return the header length in bytes.
pub(crate) fn header_len_from_prefix(bytes: &[u8]) -> Result<usize> {
    if bytes.len() < 4 {
        return Err(Error::Protocol("short header"));
    }
    match &bytes[..4] {
        b"U4RD" => Ok(HEADER),
        [b'U', b'4', b'C', _] => Ok(COMPACT_SHORT_HEADER),
        [b'U', b'4', b'W', _] => Ok(COMPACT_RDMA_HEADER),
        [b'U', b'4', b'I', _] => Ok(COMPACT_RDMA_IMM_HEADER),
        _ => Err(Error::Protocol("magic/version")),
    }
}
