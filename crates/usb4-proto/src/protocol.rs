use crate::{Error, NodeId, Result};
use std::sync::Arc;
use zerocopy::{
    FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, byteorder::little_endian as le,
};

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
pub const MAX_ROUTE_PATHS: usize = 4;
pub const MAX_TRANSIT_VCS: usize = 4;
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
            hops: 64,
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
        if self.hops == 0 || self.hops > 64 {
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

/// Small control frames are inline; data handles share immutable pooled storage.
#[derive(Clone)]
enum Payload {
    Inline([u8; 32], usize),
    Pooled(Arc<[u8; CHUNK]>, usize),
    Owned(Arc<[u8]>),
}

#[derive(Clone)]
pub struct Packet {
    pub header: FrameHeader,
    payload: Payload,
}

/// Setup-time storage. `Arc::get_mut` guarantees exclusive reuse after the last
/// packet clone retires, including clones moved to another thread.
pub struct PacketPool {
    pages: Vec<Arc<[u8; CHUNK]>>,
    cursor: usize,
}

impl PacketPool {
    pub fn new(capacity: usize) -> Self {
        Self {
            pages: (0..capacity)
                .map(|_| {
                    let boxed: Box<[u8; CHUNK]> = vec![0u8; CHUNK]
                        .into_boxed_slice()
                        .try_into()
                        .expect("CHUNK-sized slice");
                    Arc::from(boxed)
                })
                .collect(),
            cursor: 0,
        }
    }

    pub fn packet(&mut self, h: FrameHeader, data: &[u8]) -> Result<Packet> {
        self.packet_with(h, data.len(), |out| {
            out.copy_from_slice(data);
            Ok(())
        })
    }

    pub fn packet_with(
        &mut self,
        mut header: FrameHeader,
        length: usize,
        fill: impl FnOnce(&mut [u8]) -> Result<()>,
    ) -> Result<Packet> {
        if length > CHUNK {
            return Err(Error::Protocol("payload too large"));
        }
        header.length = length as u32;
        header.validate()?;
        if length <= 32 {
            let mut data = [0; 32];
            fill(&mut data[..length])?;
            return Ok(Packet {
                header,
                payload: Payload::Inline(data, length),
            });
        }
        for _ in 0..self.pages.len() {
            let index = self.cursor;
            self.cursor = (index + 1) % self.pages.len();
            if let Some(data) = Arc::get_mut(&mut self.pages[index]) {
                fill(&mut data[..length])?;
                return Ok(Packet {
                    header,
                    payload: Payload::Pooled(self.pages[index].clone(), length),
                });
            }
        }
        Err(Error::Exhausted)
    }

    pub fn decode(&mut self, bytes: &[u8]) -> Result<Packet> {
        let (h, hdr_len) = Packet::checked_header(bytes)?;
        self.packet(h, &bytes[hdr_len..])
    }
}

impl Packet {
    /// Convenience allocator for fixtures/tools. Live transports use `PacketPool`.
    pub fn new(mut header: FrameHeader, data: &[u8]) -> Result<Self> {
        if data.len() > CHUNK {
            return Err(Error::Protocol("payload too large"));
        }
        header.length = data.len() as u32;
        header.validate()?;
        let payload = if data.len() <= 32 {
            let mut bytes = [0; 32];
            bytes[..data.len()].copy_from_slice(data);
            Payload::Inline(bytes, data.len())
        } else {
            Payload::Owned(Arc::from(data))
        };
        Ok(Self { header, payload })
    }

    pub fn data(&self) -> &[u8] {
        match &self.payload {
            Payload::Inline(data, n) => &data[..*n],
            Payload::Pooled(data, n) => &data[..*n],
            Payload::Owned(data) => data,
        }
    }

    pub fn encode(&self, out: &mut [u8]) -> Result<usize> {
        self.header.validate()?;
        if self.header.length as usize != self.data().len() {
            return Err(Error::Protocol("payload length changed"));
        }
        Self::encode_with(&self.header, out, |payload| {
            payload.copy_from_slice(self.data());
            Ok(())
        })
    }

    /// Encode header and fill payload directly into `out`, writing CRC32 in place.
    pub fn encode_with(
        header: &FrameHeader,
        out: &mut [u8],
        fill: impl FnOnce(&mut [u8]) -> Result<()>,
    ) -> Result<usize> {
        header.validate()?;
        let fmt = classify_wire_format(header);
        let hdr_len = fmt.header_len();
        let n = hdr_len + header.length as usize;
        if out.len() < n {
            return Err(Error::Protocol("output capacity"));
        }
        let crc_offset = write_header_with_format(header, fmt, out);
        fill(&mut out[hdr_len..n])?;
        let crc_len = if (header.flags & FLAG_HEADER_CRC) != 0 {
            hdr_len
        } else {
            n
        };
        let crc = crc32fast::hash(&out[..crc_len]);
        put32(out, crc_offset, crc);
        Ok(n)
    }

    /// Encode header and write CRC32 in place over a caller-filled frame `frame[..hdr_len + header.length]`.
    pub fn encode_header_and_crc(frame: &mut [u8], header: &FrameHeader) -> Result<usize> {
        header.validate()?;
        let fmt = classify_wire_format(header);
        let hdr_len = fmt.header_len();
        let n = hdr_len + header.length as usize;
        if frame.len() < n {
            return Err(Error::Protocol("output capacity"));
        }
        let crc_offset = write_header_with_format(header, fmt, frame);
        let crc_len = if (header.flags & FLAG_HEADER_CRC) != 0 {
            hdr_len
        } else {
            n
        };
        let crc = crc32fast::hash(&frame[..crc_len]);
        put32(frame, crc_offset, crc);
        Ok(n)
    }

    /// Zero-shift encode when payload already resides at `frame[payload_offset..payload_offset + header.length]`.
    /// Returns `(start_offset, total_wire_len)`.
    pub fn encode_header_and_crc_at(
        frame: &mut [u8],
        payload_offset: usize,
        header: &FrameHeader,
    ) -> Result<(usize, usize)> {
        header.validate()?;
        let fmt = classify_wire_format(header);
        let hdr_len = fmt.header_len();
        let payload_len = header.length as usize;
        let end = payload_offset
            .checked_add(payload_len)
            .ok_or(Error::Protocol("output capacity"))?;
        if payload_offset < hdr_len || frame.len() < end {
            return Err(Error::Protocol("output capacity"));
        }
        let start = payload_offset - hdr_len;
        let crc_offset = write_header_with_format(header, fmt, &mut frame[start..payload_offset]);
        let wire_len = hdr_len + payload_len;
        let crc_len = if (header.flags & FLAG_HEADER_CRC) != 0 {
            hdr_len
        } else {
            wire_len
        };
        let crc = crc32fast::hash(&frame[start..start + crc_len]);
        put32(frame, start + crc_offset, crc);
        Ok((start, wire_len))
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let (h, hdr_len) = Self::checked_header(bytes)?;
        Self::new(h, &bytes[hdr_len..])
    }

    /// Verify framing and CRC32 in place, returning the header and borrowed payload slice.
    pub fn decode_raw(bytes: &[u8]) -> Result<(FrameHeader, &[u8])> {
        let (h, hdr_len) = Self::checked_header(bytes)?;
        Ok((h, &bytes[hdr_len..]))
    }

    fn checked_header(bytes: &[u8]) -> Result<(FrameHeader, usize)> {
        let (h, hdr_len, crc_offset) = decode_header_with_len(bytes)?;
        let n = hdr_len + h.length as usize;
        if bytes.len() != n {
            return Err(Error::Protocol("frame length"));
        }
        verify_crc_with(bytes, hdr_len, crc_offset, (h.flags & FLAG_HEADER_CRC) != 0)?;
        Ok((h, hdr_len))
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

#[repr(C)]
#[derive(FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
struct WireHeader {
    magic: [u8; 4],
    version: le::U16,
    kind: le::U16,
    length: le::U32,
    flags: le::U32,
    source: le::U32,
    destination: le::U32,
    hops: le::U32,
    tag_or_imm: le::U32,
    epoch: le::U64,
    connection: le::U64,
    request: le::U64,
    offset: le::U64,
    total: le::U64,
    rkey: le::U64,
    remote_offset: le::U64,
    aux: le::U64,
    crc: le::U32,
    tag_high: le::U32,
}

#[repr(C)]
#[derive(FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
struct CompactShortWire {
    magic: [u8; 3],
    kind: u8,
    source: u8,
    destination: u8,
    hops: u8,
    flags_c: u8,
    epoch: le::U16,
    conn_packed: le::U16,
    len_and_client: le::U32,
    req_low: le::U32,
    f1: le::U32,
    f2: le::U32,
    crc: le::U32,
}

#[repr(C)]
#[derive(FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
struct CompactRdmaWire {
    magic: [u8; 3],
    kind: u8,
    source: u8,
    destination: u8,
    hops: u8,
    flags_c: u8,
    epoch: le::U16,
    conn_packed: le::U16,
    len_and_client: le::U32,
    req_low: le::U32,
    f1: le::U32,
    f2: le::U32,
    rkey: le::U64,
    remote_offset: le::U64,
    crc: le::U32,
}

#[repr(C)]
#[derive(FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
struct CompactRdmaImmWire {
    magic: [u8; 3],
    kind: u8,
    source: u8,
    destination: u8,
    hops: u8,
    flags_c: u8,
    epoch: le::U16,
    conn_packed: le::U16,
    len_and_client: le::U32,
    req_low: le::U32,
    f1: le::U32,
    f2: le::U32,
    rkey: le::U64,
    remote_offset: le::U32,
    aux: le::U32,
    tag_or_imm: le::U64,
    crc: le::U32,
}

const _: () = assert!(size_of::<WireHeader>() == HEADER);
const _: () = assert!(size_of::<CompactShortWire>() == COMPACT_SHORT_HEADER);
const _: () = assert!(size_of::<CompactRdmaWire>() == COMPACT_RDMA_HEADER);
const _: () = assert!(size_of::<CompactRdmaImmWire>() == COMPACT_RDMA_IMM_HEADER);

#[inline]
fn pack_conn(connection: u64) -> Option<u16> {
    let init = connection >> 32;
    let cnt = connection & 0xFFFF_FFFF;
    if init < 64 && cnt < 1024 {
        Some(((init as u16) << 10) | (cnt as u16))
    } else {
        None
    }
}

#[inline]
fn unpack_conn(conn_packed: u16) -> u64 {
    ((u64::from(conn_packed >> 10)) << 32) | u64::from(conn_packed & 0x3FF)
}

#[inline]
fn pack_request(h: &FrameHeader) -> Option<(u16, u32)> {
    let high = h.request >> 32;
    if high == 0 {
        return Some((0, h.request as u32));
    }
    let expected_node = match h.kind {
        Kind::Data | Kind::Rts | Kind::RdmaWrite | Kind::RdmaReadReq => h.source,
        Kind::Ack | Kind::Grant | Kind::RdmaWriteAck | Kind::RdmaReadResp => h.destination,
        _ => return None,
    };
    let req_node = (h.request >> 48) as u32;
    let req_client = (h.request >> 32) & 0xFFFF;
    if req_node == expected_node && (1..4096).contains(&req_client) {
        Some((req_client as u16, h.request as u32))
    } else {
        None
    }
}

#[inline]
fn unpack_request(kind: Kind, source: u32, destination: u32, req_client: u16, req_low: u32) -> u64 {
    if req_client == 0 {
        u64::from(req_low)
    } else {
        let expected_node = match kind {
            Kind::Data | Kind::Rts | Kind::RdmaWrite | Kind::RdmaReadReq => source,
            Kind::Ack | Kind::Grant | Kind::RdmaWriteAck | Kind::RdmaReadResp => destination,
            _ => 0,
        };
        (u64::from(expected_node) << 48) | (u64::from(req_client) << 32) | u64::from(req_low)
    }
}

#[inline]
fn compact_common_ok(h: &FrameHeader) -> Option<(u16, u16, u32, u32)> {
    if h.source >= 64 || h.destination >= 64 || h.hops == 0 || h.hops > 64 || h.length > 0xF_FFFF {
        return None;
    }
    let epoch = u16::try_from(h.epoch).ok()?;
    let conn_packed = pack_conn(h.connection)?;
    let (req_client, req_low) = pack_request(h)?;
    let len_and_client = (u32::from(req_client) << 20) | h.length;
    Some((epoch, conn_packed, len_and_client, req_low))
}

#[inline]
fn pack_transport_flags(flags: u32) -> u8 {
    let mut out = 0u8;
    if (flags & FLAG_DIRECT) != 0 {
        out |= COMPACT_FLAG_DIRECT;
    }
    if (flags & FLAG_HEADER_CRC) != 0 {
        out |= COMPACT_FLAG_HEADER_CRC;
    }
    out
}

#[inline]
fn unpack_transport_flags(flags_c: u8) -> u32 {
    let mut out = 0u32;
    if (flags_c & COMPACT_FLAG_DIRECT) != 0 {
        out |= FLAG_DIRECT;
    }
    if (flags_c & COMPACT_FLAG_HEADER_CRC) != 0 {
        out |= FLAG_HEADER_CRC;
    }
    out
}

pub fn decode_header(bytes: &[u8]) -> Result<FrameHeader> {
    decode_header_with_len(bytes).map(|(h, _, _)| h)
}

pub(crate) fn decode_header_with_len(bytes: &[u8]) -> Result<(FrameHeader, usize, usize)> {
    let hdr_len = header_len_from_prefix(bytes)?;
    match hdr_len {
        HEADER => {
            let (wire, _) =
                WireHeader::ref_from_prefix(bytes).map_err(|_| Error::Protocol("short header"))?;
            if wire.magic != MAGIC || wire.version.get() != VERSION {
                return Err(Error::Protocol("magic/version"));
            }
            let header = FrameHeader {
                kind: Kind::try_from(wire.kind.get())?,
                length: wire.length.get(),
                flags: wire.flags.get(),
                source: wire.source.get(),
                destination: wire.destination.get(),
                hops: wire.hops.get(),
                tag_or_imm: u64::from(wire.tag_or_imm.get())
                    | (u64::from(wire.tag_high.get()) << 32),
                epoch: wire.epoch.get(),
                connection: wire.connection.get(),
                request: wire.request.get(),
                offset: wire.offset.get(),
                total: wire.total.get(),
                rkey: wire.rkey.get(),
                remote_offset: wire.remote_offset.get(),
                aux: wire.aux.get(),
            };
            header.validate()?;
            Ok((header, HEADER, 96))
        }
        COMPACT_SHORT_HEADER => {
            let (wire, _) = CompactShortWire::ref_from_prefix(bytes)
                .map_err(|_| Error::Protocol("short header"))?;
            let kind = Kind::try_from(u16::from(wire.kind))?;
            let allowed_mask = COMPACT_FLAG_DIRECT
                | COMPACT_FLAG_HEADER_CRC
                | COMPACT_FLAG_EAGER
                | COMPACT_FLAG_CREDIT_CLASS1;
            if (wire.flags_c & !allowed_mask) != 0 {
                return Err(Error::Protocol("compact flags"));
            }
            let source = u32::from(wire.source);
            let destination = u32::from(wire.destination);
            let lac = wire.len_and_client.get();
            let length = lac & 0xF_FFFF;
            let req_client = (lac >> 20) as u16;
            let request = unpack_request(kind, source, destination, req_client, wire.req_low.get());
            let mut flags = unpack_transport_flags(wire.flags_c);
            let f1 = u64::from(wire.f1.get());
            let f2 = u64::from(wire.f2.get());
            let (tag_or_imm, offset, total, remote_offset, aux) = match kind {
                Kind::Credit => {
                    if (wire.flags_c & COMPACT_FLAG_EAGER) != 0 || f1 != 0 || req_client != 0 {
                        return Err(Error::Protocol("compact credit"));
                    }
                    if (wire.flags_c & COMPACT_FLAG_CREDIT_CLASS1) != 0 {
                        flags |= 1;
                    }
                    (0, 0, 0, 0, f2)
                }
                Kind::RdmaWriteAck => {
                    if (wire.flags_c & (COMPACT_FLAG_EAGER | COMPACT_FLAG_CREDIT_CLASS1)) != 0
                        || f1 != 0
                    {
                        return Err(Error::Protocol("compact write ack"));
                    }
                    (0, 0, 0, 0, f2)
                }
                Kind::Ack | Kind::Grant => {
                    if (wire.flags_c & (COMPACT_FLAG_EAGER | COMPACT_FLAG_CREDIT_CLASS1)) != 0 {
                        return Err(Error::Protocol("compact ack/grant"));
                    }
                    (0, f1, 0, 0, f2)
                }
                Kind::Data => {
                    if (wire.flags_c & (COMPACT_FLAG_EAGER | COMPACT_FLAG_CREDIT_CLASS1)) != 0 {
                        return Err(Error::Protocol("compact data"));
                    }
                    (0, f1, f2, 0, 0)
                }
                Kind::Rts => {
                    if (wire.flags_c & COMPACT_FLAG_EAGER) == 0
                        || (wire.flags_c & COMPACT_FLAG_CREDIT_CLASS1) != 0
                    {
                        return Err(Error::Protocol("compact rts"));
                    }
                    flags |= FLAG_EAGER;
                    (f1, 0, u64::from(length), f2, COMPACT_RTS_AUX)
                }
                _ => return Err(Error::Protocol("compact short kind")),
            };
            let header = FrameHeader {
                kind,
                length,
                flags,
                source,
                destination,
                hops: u32::from(wire.hops),
                tag_or_imm,
                epoch: u64::from(wire.epoch.get()),
                connection: unpack_conn(wire.conn_packed.get()),
                request,
                offset,
                total,
                rkey: 0,
                remote_offset,
                aux,
            };
            header.validate()?;
            Ok((header, COMPACT_SHORT_HEADER, COMPACT_SHORT_HEADER - 4))
        }
        COMPACT_RDMA_HEADER => {
            let (wire, _) = CompactRdmaWire::ref_from_prefix(bytes)
                .map_err(|_| Error::Protocol("short header"))?;
            let kind = Kind::try_from(u16::from(wire.kind))?;
            if !matches!(
                kind,
                Kind::RdmaWrite | Kind::RdmaReadReq | Kind::RdmaReadResp
            ) {
                return Err(Error::Protocol("compact rdma kind"));
            }
            if (wire.flags_c
                & !(COMPACT_FLAG_DIRECT | COMPACT_FLAG_HEADER_CRC | COMPACT_FLAG_AUX_EQ_TOTAL))
                != 0
            {
                return Err(Error::Protocol("compact rdma flags"));
            }
            let source = u32::from(wire.source);
            let destination = u32::from(wire.destination);
            let lac = wire.len_and_client.get();
            let length = lac & 0xF_FFFF;
            let req_client = (lac >> 20) as u16;
            let request = unpack_request(kind, source, destination, req_client, wire.req_low.get());
            let total = u64::from(wire.f2.get());
            let aux = if (wire.flags_c & COMPACT_FLAG_AUX_EQ_TOTAL) != 0 {
                total
            } else {
                0
            };
            let header = FrameHeader {
                kind,
                length,
                flags: unpack_transport_flags(wire.flags_c),
                source,
                destination,
                hops: u32::from(wire.hops),
                tag_or_imm: 0,
                epoch: u64::from(wire.epoch.get()),
                connection: unpack_conn(wire.conn_packed.get()),
                request,
                offset: u64::from(wire.f1.get()),
                total,
                rkey: wire.rkey.get(),
                remote_offset: wire.remote_offset.get(),
                aux,
            };
            header.validate()?;
            Ok((header, COMPACT_RDMA_HEADER, COMPACT_RDMA_HEADER - 4))
        }
        COMPACT_RDMA_IMM_HEADER => {
            let (wire, _) = CompactRdmaImmWire::ref_from_prefix(bytes)
                .map_err(|_| Error::Protocol("short header"))?;
            let kind = Kind::try_from(u16::from(wire.kind))?;
            if kind != Kind::RdmaWrite
                || (wire.flags_c & COMPACT_FLAG_WITH_IMM) == 0
                || (wire.flags_c
                    & !(COMPACT_FLAG_DIRECT | COMPACT_FLAG_HEADER_CRC | COMPACT_FLAG_WITH_IMM))
                    != 0
            {
                return Err(Error::Protocol("compact rdma imm"));
            }
            let source = u32::from(wire.source);
            let destination = u32::from(wire.destination);
            let lac = wire.len_and_client.get();
            let length = lac & 0xF_FFFF;
            let req_client = (lac >> 20) as u16;
            let request = unpack_request(kind, source, destination, req_client, wire.req_low.get());
            let header = FrameHeader {
                kind,
                length,
                flags: unpack_transport_flags(wire.flags_c) | FLAG_WITH_IMM,
                source,
                destination,
                hops: u32::from(wire.hops),
                tag_or_imm: wire.tag_or_imm.get(),
                epoch: u64::from(wire.epoch.get()),
                connection: unpack_conn(wire.conn_packed.get()),
                request,
                offset: u64::from(wire.f1.get()),
                total: u64::from(wire.f2.get()),
                rkey: wire.rkey.get(),
                remote_offset: u64::from(wire.remote_offset.get()),
                aux: u64::from(wire.aux.get()),
            };
            header.validate()?;
            Ok((header, COMPACT_RDMA_IMM_HEADER, COMPACT_RDMA_IMM_HEADER - 4))
        }
        _ => Err(Error::Protocol("magic/version")),
    }
}

#[derive(Clone, Copy)]
struct CompactCommon {
    epoch: u16,
    conn_packed: u16,
    len_and_client: u32,
    req_low: u32,
}

#[derive(Clone, Copy)]
enum WireFormat {
    CompactShort(CompactCommon),
    CompactRdma(CompactCommon),
    CompactRdmaImm(CompactCommon),
    Full,
}

impl WireFormat {
    #[inline]
    const fn header_len(self) -> usize {
        match self {
            Self::CompactShort(_) => COMPACT_SHORT_HEADER,
            Self::CompactRdma(_) => COMPACT_RDMA_HEADER,
            Self::CompactRdmaImm(_) => COMPACT_RDMA_IMM_HEADER,
            Self::Full => HEADER,
        }
    }
}

#[inline]
fn classify_wire_format(h: &FrameHeader) -> WireFormat {
    if let Some((epoch, conn_packed, len_and_client, req_low)) = compact_common_ok(h) {
        let common = CompactCommon {
            epoch,
            conn_packed,
            len_and_client,
            req_low,
        };
        if can_encode_compact_short_body(h) {
            return WireFormat::CompactShort(common);
        }
        if can_encode_compact_rdma_body(h) {
            return WireFormat::CompactRdma(common);
        }
        if can_encode_compact_rdma_imm_body(h) {
            return WireFormat::CompactRdmaImm(common);
        }
    }
    WireFormat::Full
}

fn can_encode_compact_short_body(h: &FrameHeader) -> bool {
    if h.rkey != 0 {
        return false;
    }
    match h.kind {
        Kind::Credit => {
            (h.flags & !(COMPACT_TRANSPORT_FLAGS | 1)) == 0
                && h.length == 0
                && h.tag_or_imm == 0
                && h.offset == 0
                && h.total == 0
                && h.remote_offset == 0
                && h.aux <= u32::MAX as u64
        }
        Kind::RdmaWriteAck => {
            (h.flags & !COMPACT_TRANSPORT_FLAGS) == 0
                && h.length == 0
                && h.tag_or_imm == 0
                && h.offset == 0
                && h.total == 0
                && h.remote_offset == 0
                && h.aux <= u32::MAX as u64
        }
        Kind::Ack | Kind::Grant => {
            (h.flags & !COMPACT_TRANSPORT_FLAGS) == 0
                && h.length == 0
                && h.tag_or_imm == 0
                && h.offset <= u32::MAX as u64
                && h.total == 0
                && h.remote_offset == 0
                && h.aux <= u32::MAX as u64
        }
        Kind::Data => {
            (h.flags & !COMPACT_TRANSPORT_FLAGS) == 0
                && h.tag_or_imm == 0
                && h.offset <= u32::MAX as u64
                && h.total <= u32::MAX as u64
                && h.remote_offset == 0
                && h.aux == 0
        }
        Kind::Rts => {
            (h.flags & FLAG_EAGER) != 0
                && (h.flags & !(COMPACT_TRANSPORT_FLAGS | FLAG_EAGER)) == 0
                && h.offset == 0
                && h.total == u64::from(h.length)
                && h.aux == COMPACT_RTS_AUX
                && h.tag_or_imm <= u32::MAX as u64
                && h.remote_offset <= u32::MAX as u64
        }
        _ => false,
    }
}

fn can_encode_compact_rdma_body(h: &FrameHeader) -> bool {
    matches!(
        h.kind,
        Kind::RdmaWrite | Kind::RdmaReadReq | Kind::RdmaReadResp
    ) && (h.flags & !COMPACT_TRANSPORT_FLAGS) == 0
        && h.tag_or_imm == 0
        && h.offset <= u32::MAX as u64
        && h.total <= u32::MAX as u64
        && (h.aux == 0 || h.aux == h.total)
}

fn can_encode_compact_rdma_imm_body(h: &FrameHeader) -> bool {
    h.kind == Kind::RdmaWrite
        && (h.flags & FLAG_WITH_IMM) != 0
        && (h.flags & !(COMPACT_TRANSPORT_FLAGS | FLAG_WITH_IMM)) == 0
        && h.offset <= u32::MAX as u64
        && h.total <= u32::MAX as u64
        && h.remote_offset <= u32::MAX as u64
        && h.aux <= u32::MAX as u64
}

fn write_header_with_format(h: &FrameHeader, fmt: WireFormat, out: &mut [u8]) -> usize {
    match fmt {
        WireFormat::CompactShort(c) => {
            let mut flags_c = pack_transport_flags(h.flags);
            let (f1, f2) = match h.kind {
                Kind::Credit => {
                    if (h.flags & 1) != 0 {
                        flags_c |= COMPACT_FLAG_CREDIT_CLASS1;
                    }
                    (0u32, h.aux as u32)
                }
                Kind::RdmaWriteAck => (0u32, h.aux as u32),
                Kind::Ack | Kind::Grant => (h.offset as u32, h.aux as u32),
                Kind::Data => (h.offset as u32, h.total as u32),
                Kind::Rts => {
                    flags_c |= COMPACT_FLAG_EAGER;
                    (h.tag_or_imm as u32, h.remote_offset as u32)
                }
                _ => unreachable!(),
            };
            let wire = CompactShortWire {
                magic: COMPACT_SHORT_MAGIC,
                kind: h.kind as u8,
                source: h.source as u8,
                destination: h.destination as u8,
                hops: h.hops as u8,
                flags_c,
                epoch: le::U16::new(c.epoch),
                conn_packed: le::U16::new(c.conn_packed),
                len_and_client: le::U32::new(c.len_and_client),
                req_low: le::U32::new(c.req_low),
                f1: le::U32::new(f1),
                f2: le::U32::new(f2),
                crc: le::U32::new(0),
            };
            out[..COMPACT_SHORT_HEADER].copy_from_slice(wire.as_bytes());
            COMPACT_SHORT_HEADER - 4
        }
        WireFormat::CompactRdma(c) => {
            let mut flags_c = pack_transport_flags(h.flags);
            if h.aux != 0 && h.aux == h.total {
                flags_c |= COMPACT_FLAG_AUX_EQ_TOTAL;
            }
            let wire = CompactRdmaWire {
                magic: COMPACT_RDMA_MAGIC,
                kind: h.kind as u8,
                source: h.source as u8,
                destination: h.destination as u8,
                hops: h.hops as u8,
                flags_c,
                epoch: le::U16::new(c.epoch),
                conn_packed: le::U16::new(c.conn_packed),
                len_and_client: le::U32::new(c.len_and_client),
                req_low: le::U32::new(c.req_low),
                f1: le::U32::new(h.offset as u32),
                f2: le::U32::new(h.total as u32),
                rkey: le::U64::new(h.rkey),
                remote_offset: le::U64::new(h.remote_offset),
                crc: le::U32::new(0),
            };
            out[..COMPACT_RDMA_HEADER].copy_from_slice(wire.as_bytes());
            COMPACT_RDMA_HEADER - 4
        }
        WireFormat::CompactRdmaImm(c) => {
            let flags_c = pack_transport_flags(h.flags) | COMPACT_FLAG_WITH_IMM;
            let wire = CompactRdmaImmWire {
                magic: COMPACT_RDMA_IMM_MAGIC,
                kind: h.kind as u8,
                source: h.source as u8,
                destination: h.destination as u8,
                hops: h.hops as u8,
                flags_c,
                epoch: le::U16::new(c.epoch),
                conn_packed: le::U16::new(c.conn_packed),
                len_and_client: le::U32::new(c.len_and_client),
                req_low: le::U32::new(c.req_low),
                f1: le::U32::new(h.offset as u32),
                f2: le::U32::new(h.total as u32),
                rkey: le::U64::new(h.rkey),
                remote_offset: le::U32::new(h.remote_offset as u32),
                aux: le::U32::new(h.aux as u32),
                tag_or_imm: le::U64::new(h.tag_or_imm),
                crc: le::U32::new(0),
            };
            out[..COMPACT_RDMA_IMM_HEADER].copy_from_slice(wire.as_bytes());
            COMPACT_RDMA_IMM_HEADER - 4
        }
        WireFormat::Full => {
            let wire = WireHeader {
                magic: MAGIC,
                version: le::U16::new(VERSION),
                kind: le::U16::new(h.kind as u16),
                length: le::U32::new(h.length),
                flags: le::U32::new(h.flags),
                source: le::U32::new(h.source),
                destination: le::U32::new(h.destination),
                hops: le::U32::new(h.hops),
                tag_or_imm: le::U32::new(h.tag_or_imm as u32),
                epoch: le::U64::new(h.epoch),
                connection: le::U64::new(h.connection),
                request: le::U64::new(h.request),
                offset: le::U64::new(h.offset),
                total: le::U64::new(h.total),
                rkey: le::U64::new(h.rkey),
                remote_offset: le::U64::new(h.remote_offset),
                aux: le::U64::new(h.aux),
                crc: le::U32::new(0),
                tag_high: le::U32::new((h.tag_or_imm >> 32) as u32),
            };
            out[..HEADER].copy_from_slice(wire.as_bytes());
            96
        }
    }
}

fn put32(b: &mut [u8], o: usize, v: u32) {
    b[o..o + 4].copy_from_slice(&v.to_le_bytes());
}
#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn round_trip_data(
            data in proptest::collection::vec(any::<u8>(), 0..=CHUNK),
            tag in any::<u32>()
        ) {
            let mut h = FrameHeader::control(Kind::Data, 1, 2, 3);
            h.total = data.len() as u64;
            h.tag_or_imm = tag.into();
            let p = Packet::new(h, &data).unwrap();
            let mut b = vec![0; MAX_FRAME];
            let n = p.encode(&mut b).unwrap();
            let q = Packet::decode(&b[..n]).unwrap();
            prop_assert_eq!(q.header, p.header);
            prop_assert_eq!(q.data(), data);
        }

        #[test]
        fn round_trip_rdma_write(
            data in proptest::collection::vec(any::<u8>(), 0..=CHUNK),
            rkey in any::<u64>(),
            remote_offset in 0u64..(1u64 << 40),
            imm in any::<u32>(),
        ) {
            let mut h = FrameHeader::control(Kind::RdmaWrite, 0, 1, 7);
            h.total = data.len() as u64;
            h.rkey = rkey;
            h.remote_offset = remote_offset;
            h.flags = FLAG_WITH_IMM;
            h.tag_or_imm = imm.into();
            let p = Packet::new(h, &data).unwrap();
            let mut b = vec![0; MAX_FRAME];
            let n = p.encode(&mut b).unwrap();
            let q = Packet::decode(&b[..n]).unwrap();
            prop_assert_eq!(q.header, p.header);
            prop_assert_eq!(q.data(), data);
        }

        #[test]
        fn malformed_never_panics(data in proptest::collection::vec(any::<u8>(), 0..MAX_FRAME + 8)) {
            let _ = Packet::decode(&data);
        }
    }

    #[test]
    fn compact_wire_formats_and_fallback_round_trip() {
        // 32-byte U4C: Data, Ack, Grant, Credit, RdmaWriteAck, Eager Rts
        let mut data_h = FrameHeader::control(Kind::Data, 0, 1, 7);
        data_h.connection = 1;
        data_h.request = (1u64 << 32) | 42;
        data_h.offset = 0;
        data_h.total = 64;
        data_h.flags = FLAG_DIRECT | FLAG_HEADER_CRC;
        assert_eq!(data_h.wire_header_len(), COMPACT_SHORT_HEADER);

        let mut credit_h = FrameHeader::control(Kind::Credit, 1, 0, 7);
        credit_h.flags = 1 | FLAG_HEADER_CRC;
        credit_h.aux = 16;
        assert_eq!(credit_h.wire_header_len(), COMPACT_SHORT_HEADER);

        let mut rts_h = FrameHeader::control(Kind::Rts, 0, 1, 7);
        rts_h.connection = (1u64 << 32) | 3;
        rts_h.request = (2u64 << 32) | 9;
        rts_h.flags = FLAG_EAGER | FLAG_DIRECT | FLAG_HEADER_CRC;
        rts_h.tag_or_imm = 123;
        rts_h.remote_offset = 4;
        rts_h.aux = COMPACT_RTS_AUX;
        rts_h.length = 64;
        rts_h.total = 64;
        assert_eq!(rts_h.wire_header_len(), COMPACT_SHORT_HEADER);

        // 48-byte U4W: plain RdmaWrite, RdmaReadReq, RdmaReadResp
        let mut rw_h = FrameHeader::control(Kind::RdmaWrite, 0, 1, 7);
        rw_h.connection = 1;
        rw_h.request = (3u64 << 32) | 99;
        rw_h.total = 64;
        rw_h.rkey = 0xDEAD_BEEF_CAFE_BABEu64;
        rw_h.remote_offset = (1u64 << 35) + 4096;
        rw_h.flags = FLAG_DIRECT | FLAG_HEADER_CRC;
        assert_eq!(rw_h.wire_header_len(), COMPACT_RDMA_HEADER);

        let mut rreq_h = FrameHeader::control(Kind::RdmaReadReq, 1, 0, 7);
        rreq_h.connection = 1;
        rreq_h.request = (1u64 << 48) | (2u64 << 32) | 11;
        rreq_h.rkey = 0x1122_3344_5566_7788;
        rreq_h.remote_offset = 8192;
        rreq_h.total = 4096;
        rreq_h.aux = 4096;
        assert_eq!(rreq_h.wire_header_len(), COMPACT_RDMA_HEADER);

        // 56-byte U4I: RdmaWrite with FLAG_WITH_IMM
        let mut rwi_h = FrameHeader::control(Kind::RdmaWrite, 0, 1, 7);
        rwi_h.connection = 1;
        rwi_h.request = (1u64 << 32) | 5;
        rwi_h.total = 64;
        rwi_h.rkey = 0xCAFE_F00D;
        rwi_h.remote_offset = 1024;
        rwi_h.aux = 64;
        rwi_h.flags = FLAG_WITH_IMM | FLAG_DIRECT | FLAG_HEADER_CRC;
        rwi_h.tag_or_imm = 0x1234_5678_9ABC_DEF0;
        assert_eq!(rwi_h.wire_header_len(), COMPACT_RDMA_IMM_HEADER);

        // 104-byte U4RD fallback: OobPacket and Hello
        let mut oob_h = FrameHeader::control(Kind::OobPacket, 0, 1, 7);
        oob_h.flags = FLAG_HEADER_CRC;
        assert_eq!(oob_h.wire_header_len(), HEADER);

        for h in [data_h, credit_h, rts_h, rw_h, rreq_h, rwi_h, oob_h] {
            let payload = if h.kind.may_have_payload() && h.kind != Kind::RdmaReadReq {
                vec![0x5Au8; if h.total > 0 { 64 } else { 20 }]
            } else {
                Vec::new()
            };
            let mut h2 = h;
            if h2.kind == Kind::RdmaReadReq || h2.kind == Kind::Credit {
                // no payload
            } else {
                h2.length = payload.len() as u32;
                if h2.kind == Kind::Data || h2.kind == Kind::RdmaWrite {
                    h2.total = payload.len() as u64;
                }
            }
            let p = Packet::new(h2, &payload).unwrap();
            let mut wire = vec![0u8; MAX_FRAME];
            let n = p.encode(&mut wire).unwrap();
            assert_eq!(n, p.header.wire_len());
            let q = Packet::decode(&wire[..n]).unwrap();
            assert_eq!(q.header, p.header);
            assert_eq!(q.data(), payload);
        }
    }

    #[test]
    fn header_only_crc_and_zero_shift_encode() {
        let mut h = FrameHeader::control(Kind::RdmaWrite, 0, 1, 7);
        h.connection = 1;
        h.request = (1u64 << 32) | 10;
        h.rkey = 0xABCD;
        h.remote_offset = 64;
        h.total = 128;
        h.length = 128;
        h.flags = FLAG_HEADER_CRC | FLAG_DIRECT;

        let mut buf = vec![0u8; MAX_FRAME];
        buf[HEADER..HEADER + 128].fill(0x33);
        let (start, wire_len) = Packet::encode_header_and_crc_at(&mut buf, HEADER, &h).unwrap();
        assert_eq!(start, HEADER - COMPACT_RDMA_HEADER);
        assert_eq!(wire_len, COMPACT_RDMA_HEADER + 128);

        // Mutating payload passes with FLAG_HEADER_CRC, mutating header fails.
        let mut payload_flipped = buf[start..start + wire_len].to_vec();
        payload_flipped[wire_len - 1] ^= 0x01;
        assert!(Packet::decode(&payload_flipped).is_ok());

        let mut hdr_flipped = buf[start..start + wire_len].to_vec();
        hdr_flipped[10] ^= 0x01;
        assert!(Packet::decode(&hdr_flipped).is_err());
    }

    #[test]
    fn pooled_lifetime_and_exhaustion() {
        let mut pool = PacketPool::new(1);
        let mut h = FrameHeader::control(Kind::Data, 1, 2, 1);
        h.total = CHUNK as u64;
        let packet = pool.packet(h, &[7; CHUNK]).unwrap();
        let retained = packet.clone();
        drop(packet);
        assert!(matches!(pool.packet(h, &[8; CHUNK]), Err(Error::Exhausted)));
        let control = FrameHeader::control(Kind::Credit, 1, 2, 1);
        assert!(pool.packet(control, &[]).is_ok());
        assert_eq!(retained.data(), &[7; CHUNK]);
        std::thread::spawn(move || {
            assert_eq!(retained.data(), &[7; CHUNK]);
            drop(retained);
        })
        .join()
        .unwrap();
        let packet = pool.packet(h, &[9; CHUNK]).unwrap();
        drop(pool);
        assert_eq!(packet.data(), &[9; CHUNK]);
    }

    #[test]
    fn pooled_decode_and_failed_fill() {
        let mut pool = PacketPool::new(1);
        let mut h = FrameHeader::control(Kind::RdmaWrite, 1, 2, 1);
        h.total = CHUNK as u64;
        h.rkey = 0xDEAD_BEEF;
        assert!(
            pool.packet_with(h, CHUNK, |_| Err(Error::Disconnected))
                .is_err()
        );
        let packet = pool.packet(h, &[3; CHUNK]).unwrap();
        let mut wire = [0; MAX_FRAME];
        let n = packet.encode(&mut wire).unwrap();
        drop(packet);
        let mut decoded = pool.decode(&wire[..n]).unwrap();
        assert_eq!(decoded.data(), &[3; CHUNK]);
        decoded.header.length -= 1;
        assert!(decoded.encode(&mut wire).is_err());
        drop(decoded);
        wire[n - 1] ^= 1;
        assert!(pool.decode(&wire[..n]).is_err());
        assert!(pool.packet(h, &[4; CHUNK]).is_ok());
        assert!(matches!(
            PacketPool::new(0).packet(h, &[0; 33]),
            Err(Error::Exhausted)
        ));
    }

    #[test]
    fn corruption_and_overflow() {
        let mut h = FrameHeader::control(Kind::Data, 1, 2, 1);
        h.total = 4;
        let p = Packet::new(h, b"test").unwrap();
        let mut b = [0; MAX_FRAME];
        let n = p.encode(&mut b).unwrap();
        b[n - 1] ^= 1;
        assert!(Packet::decode(&b[..n]).is_err());
        h.offset = u64::MAX;
        assert!(Packet::new(h, b"x").is_err());

        let mut rh = FrameHeader::control(Kind::RdmaWrite, 1, 2, 1);
        rh.remote_offset = u64::MAX;
        rh.total = 1;
        assert!(rh.validate().is_err());
    }

    #[test]
    fn routing_flags_preserve_payload_flags_and_validate() {
        let mut h = FrameHeader::control(Kind::RdmaWrite, 0, 2, 1);
        h.flags = FLAG_WITH_IMM | FLAG_EAGER;
        h.set_routing(0, 0);
        assert_eq!(h.flags, FLAG_DIRECT | FLAG_WITH_IMM | FLAG_EAGER);
        assert_eq!(h.virtual_channel(), 0);
        assert_eq!(h.route_path(), 0);
        h.validate().unwrap();

        // Single-path transit VC 1 uses zero routing bits, matching v0.1.0 encoding.
        h.set_routing(1, 0);
        assert_eq!(h.flags, FLAG_WITH_IMM | FLAG_EAGER);
        assert_eq!(h.virtual_channel(), 1);
        assert_eq!(h.route_path(), 0);
        h.validate().unwrap();

        for vc in 1..=MAX_TRANSIT_VCS {
            for path in 0..MAX_ROUTE_PATHS {
                h.set_routing(vc, path);
                assert_eq!(h.virtual_channel(), vc);
                assert_eq!(h.route_path(), path);
                assert_eq!(
                    h.flags & (FLAG_WITH_IMM | FLAG_EAGER),
                    FLAG_WITH_IMM | FLAG_EAGER
                );
                h.validate().unwrap();
            }
        }

        // Direct + transit bits together are rejected.
        let mut bad_direct = FrameHeader::control(Kind::Data, 0, 1, 1);
        bad_direct.flags = FLAG_DIRECT | (1 << FLAG_PATH_SHIFT);
        assert!(bad_direct.validate().is_err());

        // Out-of-range transit VC (>= MAX_VCS) is rejected.
        let mut bad_vc = FrameHeader::control(Kind::Data, 0, 1, 1);
        bad_vc.flags = (MAX_TRANSIT_VCS as u32) << FLAG_VC_SHIFT;
        assert!(bad_vc.validate().is_err());

        // Credit frame VC class validation.
        let mut credit = FrameHeader::control(Kind::Credit, 0, 1, 1);
        credit.flags = (MAX_VCS - 1) as u32;
        credit.validate().unwrap();
        credit.flags = MAX_VCS as u32;
        assert!(credit.validate().is_err());
        // Credit frame rejects FLAG_DIRECT and nonzero req_client on compact U4C.
        credit.flags = FLAG_DIRECT | (1 << FLAG_PATH_SHIFT);
        assert!(credit.validate().is_err());
        let compact_credit = FrameHeader::control(Kind::Credit, 0, 1, 1);
        let mut buf = [0u8; COMPACT_SHORT_HEADER];
        assert_eq!(
            write_header_with_format(
                &compact_credit,
                classify_wire_format(&compact_credit),
                &mut buf,
            ),
            COMPACT_SHORT_HEADER - 4
        );
        // Set req_client = 1 in len_and_client (upper 12 bits) and recompute header CRC.
        let mut wire = CompactShortWire::read_from_bytes(&buf).unwrap();
        wire.len_and_client
            .set(wire.len_and_client.get() | (1u32 << 20));
        let raw = wire.as_mut_bytes();
        let crc = crc32fast::hash(&raw[..COMPACT_SHORT_HEADER - 4]);
        raw[COMPACT_SHORT_HEADER - 4..].copy_from_slice(&crc.to_le_bytes());
        assert!(decode_header(raw).is_err());
    }
}
