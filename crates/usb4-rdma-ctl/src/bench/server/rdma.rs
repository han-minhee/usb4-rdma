use anyhow::{Result, ensure};
use std::{io::BufReader, net::TcpStream, time::Duration};
use usb4_rdma_core::{WcOpcode, WcStatus};

use super::super::proto::{ControlReq, ControlResp, recv_json, send_json};
use super::super::{
    RdmaPeer, VERIFY_BOUNDARY_SIZES, VERIFY_IMM_SEQ, drive_pipelined_cq, poll_exact,
    rdma_allreduce_round, read_crc_mr, send_done, write_pattern_mr,
};

pub(super) fn handle_rdma_send_ping_pong(
    writer: &mut TcpStream,
    r: &RdmaPeer,
    size: usize,
    warmup: usize,
    iters: usize,
) -> Result<()> {
    ensure!(size <= r.mr.len(), "size exceeds server MR");
    send_json(writer, &ControlResp::Ready)?;
    for i in 0..(warmup + iters) {
        let wr = (i as u64 + 1) * 2;
        r.qp.post_recv(wr, &r.mr, 0..size, 1)?;
        poll_exact(&r.cq, wr)?;
        r.qp.post_send(wr + 1, &r.mr, 0..size, 2)?;
        poll_exact(&r.cq, wr + 1)?;
    }
    let crc = read_crc_mr(&r.mr, 0, size)?;
    send_done(writer, crc, (size as u64) * ((warmup + iters) as u64))
}

pub(super) fn handle_rdma_duplex_write(
    reader: &mut BufReader<TcpStream>,
    writer: &mut TcpStream,
    r: &mut RdmaPeer,
    size: usize,
    iters: usize,
    peer_rkey: u64,
    inflight: usize,
) -> Result<()> {
    r.remote_rkey = peer_rkey;
    let needed = size
        .checked_mul(2)
        .ok_or_else(|| anyhow::anyhow!("RDMA duplex size overflow"))?;
    ensure!(needed <= r.mr.len(), "MR must hold send + recv halves");
    write_pattern_mr(&r.mr, 0, size, 0x3C)?;
    send_json(writer, &ControlResp::Ready)?;
    // Wait for the initiator's starting counters before sending any payload.
    ensure!(
        matches!(recv_json(reader)?, ControlReq::RdmaDuplexStart),
        "expected RDMA duplex start"
    );
    drive_pipelined_cq(
        &r.cq,
        iters,
        inflight,
        |posted| {
            r.qp.post_rdma_write(
                10_000 + posted as u64,
                &r.mr,
                0..size,
                r.remote_rkey,
                size as u64,
            )?;
            Ok(())
        },
        |wc| {
            ensure!(
                wc.status == WcStatus::Success,
                "RDMA duplex server error: {wc:?}"
            );
            Ok(())
        },
    )?;
    ensure!(
        matches!(recv_json(reader)?, ControlReq::RdmaDuplexFinish),
        "expected RDMA duplex finish"
    );
    let bytes = (size as u64) * (iters as u64);
    send_json(writer, &ControlResp::RdmaDuplexTransferred { bytes })
}

pub(super) fn handle_allreduce_rdma(
    writer: &mut TcpStream,
    r: &mut RdmaPeer,
    elems: usize,
    warmup: usize,
    iters: usize,
    peer_rkey: u64,
) -> Result<()> {
    r.remote_rkey = peer_rkey;
    let bytes = elems
        .checked_mul(4)
        .ok_or_else(|| anyhow::anyhow!("AllReduce size overflow"))?;
    let needed = bytes
        .checked_mul(3)
        .ok_or_else(|| anyhow::anyhow!("AllReduce buffer size overflow"))?;
    ensure!(
        needed <= r.mr.len(),
        "MR must hold send + double-buffered recv halves"
    );
    ensure!(
        warmup.checked_add(iters).is_some(),
        "AllReduce iteration overflow"
    );
    let local_vals = vec![2.0f32; elems];
    let send_bytes: Vec<u8> = local_vals.iter().flat_map(|v| v.to_le_bytes()).collect();
    r.mr.write_bytes(0, &send_bytes)?;
    let mut out_vals = vec![0.0f32; elems];
    send_json(writer, &ControlResp::Ready)?;
    for i in 0..(warmup + iters) {
        rdma_allreduce_round(
            r,
            i,
            50_000 + (i as u64) * 2,
            bytes,
            i as u64,
            &local_vals,
            &mut out_vals,
        )?;
    }
    ensure!(
        out_vals.iter().all(|&v| (v - 3.0).abs() < 1e-6),
        "RDMA AllReduce numerical mismatch"
    );
    send_done(writer, 0, bytes as u64)
}

pub(super) fn handle_rdma_send_uni(
    writer: &mut TcpStream,
    r: &RdmaPeer,
    size: usize,
    iters: usize,
    verify: bool,
) -> Result<()> {
    ensure!(size <= r.mr.len(), "size exceeds server MR");
    let slots = (r.mr.len() / size.max(1)).clamp(1, 16);
    let recv_depth = iters.min(slots);
    let mut posted = 0usize;
    while posted < recv_depth {
        let off = (posted % slots) * size;
        r.qp.post_recv(
            80_000 + posted as u64,
            &r.mr,
            off..(off + size),
            posted as u64 + 1,
        )?;
        posted += 1;
    }
    send_json(writer, &ControlResp::Ready)?;
    let mut completed = 0usize;
    while completed < iters {
        let wc = r.cq.poll_blocking(Duration::from_secs(30))?;
        ensure!(
            wc.status == WcStatus::Success && wc.opcode == WcOpcode::Recv,
            "RDMA send-bw recv completion failed: {wc:?}"
        );
        completed += 1;
        if posted < iters {
            let off = (posted % slots) * size;
            r.qp.post_recv(
                80_000 + posted as u64,
                &r.mr,
                off..(off + size),
                posted as u64 + 1,
            )?;
            posted += 1;
        }
    }
    let crc32 = if verify && iters > 0 {
        let last_off = ((iters - 1) % slots) * size;
        read_crc_mr(&r.mr, last_off, size)?
    } else {
        0
    };
    send_done(writer, crc32, (size as u64) * (iters as u64))
}

pub(super) fn handle_rdma_mixed(
    writer: &mut TcpStream,
    r: &mut RdmaPeer,
    bulk_size: usize,
    lat_size: usize,
    lat_iters: usize,
    peer_rkey: u64,
) -> Result<()> {
    r.remote_rkey = peer_rkey;
    let needed = bulk_size
        .checked_add(lat_size)
        .ok_or_else(|| anyhow::anyhow!("mixed size overflow"))?;
    ensure!(
        needed <= r.mr.len(),
        "MR must hold bulk + mixed latency regions"
    );
    let listener = r
        .listener
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("missing server listener"))?;
    let lat_cq = r.ctx.create_cq()?;
    send_json(writer, &ControlResp::Ready)?;
    let lat_qp = listener.accept(&lat_cq, &lat_cq, Duration::from_secs(15))?;
    let lat_off = bulk_size;
    for i in 0..lat_iters {
        let wr = 100_000 + (i as u64) * 2;
        lat_qp.post_recv(wr, &r.mr, lat_off..(lat_off + lat_size), 1)?;
        poll_exact(&lat_cq, wr)?;
        lat_qp.post_send(wr + 1, &r.mr, lat_off..(lat_off + lat_size), 2)?;
        poll_exact(&lat_cq, wr + 1)?;
    }
    // Wait for initiator's finish barrier after its bulk thread joins.
    lat_qp.post_recv(109_999, &r.dummy_mr, 0..16, 0x99)?;
    poll_exact(&lat_cq, 109_999)?;
    let crc = read_crc_mr(&r.mr, 0, bulk_size)?;
    send_done(writer, crc, bulk_size as u64)
}

pub(super) fn handle_rdma_idle_wake(
    writer: &mut TcpStream,
    r: &RdmaPeer,
    size: usize,
    iters: usize,
) -> Result<()> {
    ensure!(iters > 0, "idle-wake iteration count must be positive");
    ensure!(size <= r.mr.len(), "size exceeds server MR");
    for i in 0..iters {
        let wr = 110_000 + (i as u64) * 2;
        r.qp.post_recv(wr, &r.mr, 0..size, 1)?;
        if i == 0 {
            send_json(writer, &ControlResp::Ready)?;
        }
        let wc =
            r.cq.poll_blocking_idle(Duration::ZERO, Some(Duration::from_secs(30)))?;
        ensure!(
            wc.status == WcStatus::Success && wc.wr_id == wr && wc.opcode == WcOpcode::Recv,
            "idle-wake server recv failed: {wc:?}"
        );
        r.qp.post_send(wr + 1, &r.mr, 0..size, 2)?;
        poll_exact(&r.cq, wr + 1)?;
    }
    let crc = read_crc_mr(&r.mr, 0, size)?;
    send_done(writer, crc, (size as u64) * (iters as u64))
}

pub(super) fn handle_rdma_verify(
    writer: &mut TcpStream,
    r: &mut RdmaPeer,
    max_size: usize,
    peer_rkey: u64,
) -> Result<()> {
    r.remote_rkey = peer_rkey;
    let cap = max_size.min(r.mr.len() / 2);
    let sizes: Vec<usize> = VERIFY_BOUNDARY_SIZES
        .iter()
        .copied()
        .filter(|&s| s <= cap)
        .collect();
    ensure!(!sizes.is_empty(), "MR too small for verify boundaries");
    send_json(writer, &ControlResp::Ready)?;

    // Phase 1: boundary Send/Recv echo with tag verification.
    let mut total_bytes = 0u64;
    for (idx, &sz) in sizes.iter().enumerate() {
        let base = 120_000 + (idx as u64) * 2;
        r.qp.post_recv(base, &r.mr, 0..sz, 0x100 + idx as u64)?;
        let wc = poll_exact(&r.cq, base)?;
        ensure!(
            wc.opcode == WcOpcode::Recv
                && wc.byte_len == sz as u64
                && wc.tag_or_imm == 0x100 + idx as u64,
            "verify Phase 1 recv mismatch at size={sz}: {wc:?}"
        );
        r.qp.post_send(base + 1, &r.mr, 0..sz, 0x200 + idx as u64)?;
        poll_exact(&r.cq, base + 1)?;
        total_bytes += sz as u64;
    }

    // Phase 3 barrier: post 3 immediate receives before signaling readiness.
    let imm_sz = 4096usize.min(cap);
    for (idx, _) in VERIFY_IMM_SEQ.iter().enumerate() {
        r.qp.post_recv(121_000 + idx as u64, &r.dummy_mr, 0..16, 0)?;
    }
    r.dummy_mr.write_bytes(0, b"RDMA_IMM_READY!!")?;
    r.qp.post_send(120_999, &r.dummy_mr, 0..16, 0x300)?;
    poll_exact(&r.cq, 120_999)?;

    for (idx, &expected_imm) in VERIFY_IMM_SEQ.iter().enumerate() {
        let wc = poll_exact(&r.cq, 121_000 + idx as u64)?;
        ensure!(
            wc.opcode == WcOpcode::RecvRdmaWithImm && wc.has_imm && wc.tag_or_imm == expected_imm,
            "verify Phase 3 imm ordering mismatch at idx={idx}: {wc:?}"
        );
    }

    // Verify payload written by last immediate write and echo back imm response.
    let imm_crc = read_crc_mr(&r.mr, 0, imm_sz)?;
    r.qp.post_rdma_write_imm(
        121_100,
        &r.mr,
        0..imm_sz,
        r.remote_rkey,
        0,
        VERIFY_IMM_SEQ[2] ^ 0xFFFF,
    )?;
    poll_exact(&r.cq, 121_100)?;
    total_bytes += (imm_sz as u64) * (VERIFY_IMM_SEQ.len() as u64);

    send_done(writer, imm_crc, total_bytes)
}
