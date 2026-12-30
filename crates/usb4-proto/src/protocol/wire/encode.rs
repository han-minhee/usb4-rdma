use super::*;

#[derive(Clone, Copy)]
pub(in crate::protocol) struct CompactCommon {
    pub(in crate::protocol) epoch: u16,
    pub(in crate::protocol) conn_packed: u16,
    pub(in crate::protocol) len_and_client: u32,
    pub(in crate::protocol) req_low: u32,
}

#[derive(Clone, Copy)]
pub(in crate::protocol) enum WireFormat {
    CompactShort(CompactCommon),
    CompactRdma(CompactCommon),
    CompactRdmaImm(CompactCommon),
    Full,
}

impl WireFormat {
    #[inline]
    pub(in crate::protocol) const fn header_len(self) -> usize {
        match self {
            Self::CompactShort(_) => COMPACT_SHORT_HEADER,
            Self::CompactRdma(_) => COMPACT_RDMA_HEADER,
            Self::CompactRdmaImm(_) => COMPACT_RDMA_IMM_HEADER,
            Self::Full => HEADER,
        }
    }
}

#[inline]
pub(in crate::protocol) fn classify_wire_format(h: &FrameHeader) -> WireFormat {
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

pub(in crate::protocol) fn can_encode_compact_short_body(h: &FrameHeader) -> bool {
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

pub(in crate::protocol) fn can_encode_compact_rdma_body(h: &FrameHeader) -> bool {
    matches!(
        h.kind,
        Kind::RdmaWrite | Kind::RdmaReadReq | Kind::RdmaReadResp
    ) && (h.flags & !COMPACT_TRANSPORT_FLAGS) == 0
        && h.tag_or_imm == 0
        && h.offset <= u32::MAX as u64
        && h.total <= u32::MAX as u64
        && (h.aux == 0 || h.aux == h.total)
}

pub(in crate::protocol) fn can_encode_compact_rdma_imm_body(h: &FrameHeader) -> bool {
    h.kind == Kind::RdmaWrite
        && (h.flags & FLAG_WITH_IMM) != 0
        && (h.flags & !(COMPACT_TRANSPORT_FLAGS | FLAG_WITH_IMM)) == 0
        && h.offset <= u32::MAX as u64
        && h.total <= u32::MAX as u64
        && h.remote_offset <= u32::MAX as u64
        && h.aux <= u32::MAX as u64
}

pub(in crate::protocol) fn write_header_with_format(
    h: &FrameHeader,
    fmt: WireFormat,
    out: &mut [u8],
) -> usize {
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

pub(in crate::protocol) fn put32(b: &mut [u8], o: usize, v: u32) {
    b[o..o + 4].copy_from_slice(&v.to_le_bytes());
}
