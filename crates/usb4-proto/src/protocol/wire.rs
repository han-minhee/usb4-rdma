use crate::{Error, NodeId, Result};
use std::sync::Arc;
use zerocopy::{
    FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, byteorder::little_endian as le,
};

#[allow(unused_imports)]
use super::*;

#[repr(C)]
#[derive(FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
pub(super) struct WireHeader {
    pub(super) magic: [u8; 4],
    pub(super) version: le::U16,
    pub(super) kind: le::U16,
    pub(super) length: le::U32,
    pub(super) flags: le::U32,
    pub(super) source: le::U32,
    pub(super) destination: le::U32,
    pub(super) hops: le::U32,
    pub(super) tag_or_imm: le::U32,
    pub(super) epoch: le::U64,
    pub(super) connection: le::U64,
    pub(super) request: le::U64,
    pub(super) offset: le::U64,
    pub(super) total: le::U64,
    pub(super) rkey: le::U64,
    pub(super) remote_offset: le::U64,
    pub(super) aux: le::U64,
    pub(super) crc: le::U32,
    pub(super) tag_high: le::U32,
}

#[repr(C)]
#[derive(FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
pub(super) struct CompactShortWire {
    pub(super) magic: [u8; 3],
    pub(super) kind: u8,
    pub(super) source: u8,
    pub(super) destination: u8,
    pub(super) hops: u8,
    pub(super) flags_c: u8,
    pub(super) epoch: le::U16,
    pub(super) conn_packed: le::U16,
    pub(super) len_and_client: le::U32,
    pub(super) req_low: le::U32,
    pub(super) f1: le::U32,
    pub(super) f2: le::U32,
    pub(super) crc: le::U32,
}

#[repr(C)]
#[derive(FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
pub(super) struct CompactRdmaWire {
    pub(super) magic: [u8; 3],
    pub(super) kind: u8,
    pub(super) source: u8,
    pub(super) destination: u8,
    pub(super) hops: u8,
    pub(super) flags_c: u8,
    pub(super) epoch: le::U16,
    pub(super) conn_packed: le::U16,
    pub(super) len_and_client: le::U32,
    pub(super) req_low: le::U32,
    pub(super) f1: le::U32,
    pub(super) f2: le::U32,
    pub(super) rkey: le::U64,
    pub(super) remote_offset: le::U64,
    pub(super) crc: le::U32,
}

#[repr(C)]
#[derive(FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
pub(super) struct CompactRdmaImmWire {
    pub(super) magic: [u8; 3],
    pub(super) kind: u8,
    pub(super) source: u8,
    pub(super) destination: u8,
    pub(super) hops: u8,
    pub(super) flags_c: u8,
    pub(super) epoch: le::U16,
    pub(super) conn_packed: le::U16,
    pub(super) len_and_client: le::U32,
    pub(super) req_low: le::U32,
    pub(super) f1: le::U32,
    pub(super) f2: le::U32,
    pub(super) rkey: le::U64,
    pub(super) remote_offset: le::U32,
    pub(super) aux: le::U32,
    pub(super) tag_or_imm: le::U64,
    pub(super) crc: le::U32,
}

pub(super) const _: () = assert!(size_of::<WireHeader>() == HEADER);

pub(super) const _: () = assert!(size_of::<CompactShortWire>() == COMPACT_SHORT_HEADER);

pub(super) const _: () = assert!(size_of::<CompactRdmaWire>() == COMPACT_RDMA_HEADER);

pub(super) const _: () = assert!(size_of::<CompactRdmaImmWire>() == COMPACT_RDMA_IMM_HEADER);

#[inline]
pub(super) fn pack_conn(connection: u64) -> Option<u16> {
    let init = connection >> 32;
    let cnt = connection & 0xFFFF_FFFF;
    if init < 64 && cnt < 1024 {
        Some(((init as u16) << 10) | (cnt as u16))
    } else {
        None
    }
}

#[inline]
pub(super) fn unpack_conn(conn_packed: u16) -> u64 {
    ((u64::from(conn_packed >> 10)) << 32) | u64::from(conn_packed & 0x3FF)
}

#[inline]
pub(super) fn pack_request(h: &FrameHeader) -> Option<(u16, u32)> {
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
pub(super) fn unpack_request(
    kind: Kind,
    source: u32,
    destination: u32,
    req_client: u16,
    req_low: u32,
) -> u64 {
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
pub(super) fn compact_common_ok(h: &FrameHeader) -> Option<(u16, u16, u32, u32)> {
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
pub(super) fn pack_transport_flags(flags: u32) -> u8 {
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
pub(super) fn unpack_transport_flags(flags_c: u8) -> u32 {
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
pub(super) struct CompactCommon {
    pub(super) epoch: u16,
    pub(super) conn_packed: u16,
    pub(super) len_and_client: u32,
    pub(super) req_low: u32,
}

#[derive(Clone, Copy)]
pub(super) enum WireFormat {
    CompactShort(CompactCommon),
    CompactRdma(CompactCommon),
    CompactRdmaImm(CompactCommon),
    Full,
}

impl WireFormat {
    #[inline]
    pub(super) const fn header_len(self) -> usize {
        match self {
            Self::CompactShort(_) => COMPACT_SHORT_HEADER,
            Self::CompactRdma(_) => COMPACT_RDMA_HEADER,
            Self::CompactRdmaImm(_) => COMPACT_RDMA_IMM_HEADER,
            Self::Full => HEADER,
        }
    }
}

#[inline]
pub(super) fn classify_wire_format(h: &FrameHeader) -> WireFormat {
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

pub(super) fn can_encode_compact_short_body(h: &FrameHeader) -> bool {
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

pub(super) fn can_encode_compact_rdma_body(h: &FrameHeader) -> bool {
    matches!(
        h.kind,
        Kind::RdmaWrite | Kind::RdmaReadReq | Kind::RdmaReadResp
    ) && (h.flags & !COMPACT_TRANSPORT_FLAGS) == 0
        && h.tag_or_imm == 0
        && h.offset <= u32::MAX as u64
        && h.total <= u32::MAX as u64
        && (h.aux == 0 || h.aux == h.total)
}

pub(super) fn can_encode_compact_rdma_imm_body(h: &FrameHeader) -> bool {
    h.kind == Kind::RdmaWrite
        && (h.flags & FLAG_WITH_IMM) != 0
        && (h.flags & !(COMPACT_TRANSPORT_FLAGS | FLAG_WITH_IMM)) == 0
        && h.offset <= u32::MAX as u64
        && h.total <= u32::MAX as u64
        && h.remote_offset <= u32::MAX as u64
        && h.aux <= u32::MAX as u64
}

pub(super) fn write_header_with_format(h: &FrameHeader, fmt: WireFormat, out: &mut [u8]) -> usize {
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

pub(super) fn put32(b: &mut [u8], o: usize, v: u32) {
    b[o..o + 4].copy_from_slice(&v.to_le_bytes());
}
