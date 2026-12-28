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

#[test]
fn extended_hops_and_all_transit_vcs_round_trip() {
    let mut buf = [0u8; MAX_FRAME];
    for hops in [1u32, DEFAULT_HOPS, MAX_HOPS] {
        // Compact U4C path (node < 64, direct VC 0).
        let mut ch = FrameHeader::control(Kind::Data, 0, 1, 7);
        ch.connection = 1;
        ch.request = 10;
        ch.hops = hops;
        ch.total = 4;
        ch.flags = FLAG_DIRECT | FLAG_HEADER_CRC;
        assert_eq!(ch.wire_header_len(), COMPACT_SHORT_HEADER);
        let cp = Packet::new(ch, b"abcd").unwrap();
        let cn = cp.encode(&mut buf).unwrap();
        let cq = Packet::decode(&buf[..cn]).unwrap();
        assert_eq!(cq.header.hops, hops);

        // Full U4RD path (node >= 64).
        let mut fh = FrameHeader::control(Kind::Data, 64, 128, 7);
        fh.hops = hops;
        fh.total = 4;
        fh.set_routing(MAX_TRANSIT_VCS, MAX_ROUTE_PATHS - 1);
        assert_eq!(fh.wire_header_len(), HEADER);
        let fp = Packet::new(fh, b"wxyz").unwrap();
        let fn_len = fp.encode(&mut buf).unwrap();
        let fq = Packet::decode(&buf[..fn_len]).unwrap();
        assert_eq!(fq.header.hops, hops);
        assert_eq!(fq.header.virtual_channel(), MAX_TRANSIT_VCS);
        assert_eq!(fq.header.route_path(), MAX_ROUTE_PATHS - 1);
    }

    for invalid_hops in [0u32, MAX_HOPS + 1] {
        let mut bad = FrameHeader::control(Kind::Data, 0, 1, 7);
        bad.hops = invalid_hops;
        assert!(bad.validate().is_err());
    }

    for vc in 1..=MAX_TRANSIT_VCS {
        for path in 0..MAX_ROUTE_PATHS {
            let mut h = FrameHeader::control(Kind::Data, 0, 2, 7);
            h.hops = 128;
            h.total = 4;
            h.set_routing(vc, path);
            let p = Packet::new(h, b"test").unwrap();
            let n = p.encode(&mut buf).unwrap();
            let q = Packet::decode(&buf[..n]).unwrap();
            assert_eq!(q.header.virtual_channel(), vc);
            assert_eq!(q.header.route_path(), path);
            assert_eq!(q.header.hops, 128);
        }
    }

    for vc in 0..MAX_VCS {
        let mut credit = FrameHeader::control(Kind::Credit, 1, 0, 7);
        credit.flags = vc as u32;
        credit.aux = 8;
        let expected_hdr = if vc <= 1 {
            COMPACT_SHORT_HEADER
        } else {
            HEADER
        };
        assert_eq!(credit.wire_header_len(), expected_hdr);
        let p = Packet::new(credit, &[]).unwrap();
        let n = p.encode(&mut buf).unwrap();
        let q = Packet::decode(&buf[..n]).unwrap();
        assert_eq!(q.header.flags, vc as u32);
        assert_eq!(q.header.aux, 8);
    }
}
