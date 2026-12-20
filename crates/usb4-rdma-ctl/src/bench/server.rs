use anyhow::{Context as _, Result, ensure};
use clap::{Subcommand, ValueEnum};
use proto::{ControlReq, ControlResp, recv_json, send_json};
use stats::{
    AllReduceResult, BandwidthResult, BenchReport, DuplexTiming, IdleWakeResult, LatencyResult,
    MixedResult, VerifyResult, print_report, summarize_latency,
};
use std::{
    io::{BufReader, Read, Write},
    net::{IpAddr, SocketAddr, TcpListener, TcpStream},
    path::PathBuf,
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, Instant},
};
use usb4_rdma_core::{
    AccessFlags, CompletionQueue, Context, EndpointHandle, Listener, OwnedMr, ProtectionDomain,
    QueuePair, WcOpcode, WcStatus,
};

#[allow(unused_imports)]
use super::client::*;
#[allow(unused_imports)]
use super::helpers::*;
#[allow(unused_imports)]
use super::*;

pub(super) fn run_server(
    bind: &str,
    rdma_socket: Option<&PathBuf>,
    mr_bytes: usize,
    once: bool,
) -> Result<()> {
    let listener = TcpListener::bind(bind).with_context(|| format!("bind control {bind}"))?;
    let local_ip = listener.local_addr()?.ip();
    eprintln!(
        "usb4-rdma-ctl bench server listening on {}",
        listener.local_addr()?
    );

    loop {
        let (ctrl, peer_addr) = listener.accept()?;
        eprintln!("client connected from {peer_addr}");
        if let Err(e) = handle_client(ctrl, local_ip, peer_addr.ip(), rdma_socket, mr_bytes) {
            eprintln!("client session ended with error: {e:#}");
            if once {
                return Err(e);
            }
        }
        if once {
            break;
        }
    }
    Ok(())
}

pub(super) fn handle_client(
    ctrl: TcpStream,
    local_ip: IpAddr,
    peer_ip: IpAddr,
    rdma_socket: Option<&PathBuf>,
    mr_bytes: usize,
) -> Result<()> {
    setup_tcp_stream(&ctrl)?;
    let mut writer = ctrl.try_clone()?;
    let mut reader = BufReader::new(ctrl);

    let data_listener = TcpListener::bind((local_ip, 0))?;
    let data_port = data_listener.local_addr()?.port();

    let hello: ControlReq = recv_json(&mut reader)?;
    let (want_rdma, client_rkey, client_mr_len) = match hello {
        ControlReq::Hello {
            want_rdma,
            client_rkey,
            client_mr_len,
            ..
        } => (
            want_rdma,
            client_rkey.unwrap_or(0),
            client_mr_len.unwrap_or(mr_bytes),
        ),
        other => anyhow::bail!("expected Hello, got {other:?}"),
    };

    let mut rdma_state: Option<RdmaPeer> = None;
    let mut scratch = vec![0u8; 16 * 1024 * 1024];

    if want_rdma && let Some(sock) = rdma_socket {
        let (ctx, pd, cq, mr, dummy_mr) = alloc_rdma_base(sock, mr_bytes)?;
        let r_listener = pd.listen()?;
        let handle = r_listener.handle().to_bytes();
        let server_rkey = mr.rkey();

        send_json(
            &mut writer,
            &ControlResp::HelloAck {
                rdma_available: true,
                server_handle: Some(handle),
                server_rkey: Some(server_rkey),
                server_mr_len: Some(mr_bytes),
                data_port,
            },
        )?;

        let qp = r_listener.accept(&cq, &cq, Duration::from_secs(15))?;
        rdma_state = Some(RdmaPeer {
            ctx,
            pd,
            cq,
            qp,
            mr,
            dummy_mr,
            remote_rkey: client_rkey,
            remote_mr_len: client_mr_len,
            listener: Some(r_listener),
            server_handle: None,
        });
    } else {
        send_json(
            &mut writer,
            &ControlResp::HelloAck {
                rdma_available: false,
                server_handle: None,
                server_rkey: None,
                server_mr_len: None,
                data_port,
            },
        )?;
    }

    loop {
        let req: ControlReq = recv_json(&mut reader)?;
        match req {
            ControlReq::Quit => {
                send_done(&mut writer, 0, 0)?;
                break;
            }
            ControlReq::TcpPingPong {
                size,
                warmup,
                iters,
            } => {
                ensure!(size <= MAX_BENCH_BYTES, "TCP ping-pong size exceeds limit");
                ensure!(
                    warmup.checked_add(iters).is_some(),
                    "TCP ping-pong iteration overflow"
                );
                if scratch.len() < size {
                    scratch.resize(size, 0);
                }
                send_json(&mut writer, &ControlResp::Ready)?;
                let mut data = accept_data(&data_listener, peer_ip)?;
                let buf = &mut scratch[..size];
                for _ in 0..(warmup + iters) {
                    data.read_exact(buf)?;
                    data.write_all(buf)?;
                }
                send_done(
                    &mut writer,
                    crc32fast::hash(buf),
                    (size as u64).saturating_mul((warmup + iters) as u64),
                )?;
            }
            ControlReq::TcpUniRecv { size, iters } => {
                ensure!(size <= MAX_BENCH_BYTES, "TCP uni size exceeds limit");
                if scratch.len() < size {
                    scratch.resize(size, 0);
                }
                send_json(&mut writer, &ControlResp::Ready)?;
                let mut data = accept_data(&data_listener, peer_ip)?;
                let buf = &mut scratch[..size];
                let mut last_crc = 0u32;
                for _ in 0..iters {
                    data.read_exact(buf)?;
                    last_crc = crc32fast::hash(buf);
                }
                data.write_all(&[1u8])?;
                send_done(
                    &mut writer,
                    last_crc,
                    (size as u64).saturating_mul(iters as u64),
                )?;
            }
            ControlReq::TcpDuplex { size, iters } => {
                ensure!(size <= MAX_BENCH_BYTES, "TCP duplex size exceeds limit");
                if scratch.len() < size {
                    scratch.resize(size, 0);
                }
                fill_pattern(&mut scratch[..size], 0x5A);
                send_json(&mut writer, &ControlResp::Ready)?;
                let mut rx = accept_data(&data_listener, peer_ip)?;
                let mut tx = rx.try_clone()?;
                let send_buf = scratch[..size].to_vec();
                let mut recv_buf = vec![0u8; size];
                let (crc, total) = std::thread::scope(|s| -> Result<(u32, u64)> {
                    let sender = s.spawn(move || -> Result<()> {
                        for _ in 0..iters {
                            tx.write_all(&send_buf)?;
                        }
                        Ok(())
                    });
                    for _ in 0..iters {
                        rx.read_exact(&mut recv_buf)?;
                    }
                    sender.join().expect("tcp duplex sender thread")?;
                    Ok((
                        crc32fast::hash(&recv_buf),
                        (size as u64).saturating_mul(iters as u64),
                    ))
                })?;
                send_done(&mut writer, crc, total)?;
            }
            ControlReq::RdmaPreparePattern { size, seed } => {
                let r = rdma_state
                    .as_ref()
                    .ok_or_else(|| anyhow::anyhow!("RDMA not initialized"))?;
                ensure!(size <= r.mr.len(), "size exceeds server MR");
                let crc = write_pattern_mr(&r.mr, 0, size, seed)?;
                send_done(&mut writer, crc, size as u64)?;
            }
            ControlReq::RdmaVerifyCrc { offset, size } => {
                let r = rdma_state
                    .as_ref()
                    .ok_or_else(|| anyhow::anyhow!("RDMA not initialized"))?;
                let crc = read_crc_mr(&r.mr, offset, size)?;
                send_done(&mut writer, crc, size as u64)?;
            }
            ControlReq::RdmaSendPingPong {
                size,
                warmup,
                iters,
            } => {
                let r = rdma_state
                    .as_ref()
                    .ok_or_else(|| anyhow::anyhow!("RDMA not initialized"))?;
                ensure!(size <= r.mr.len(), "size exceeds server MR");
                send_json(&mut writer, &ControlResp::Ready)?;
                for i in 0..(warmup + iters) {
                    let wr = (i as u64 + 1) * 2;
                    r.qp.post_recv(wr, &r.mr, 0..size, 1)?;
                    poll_exact(&r.cq, wr)?;
                    r.qp.post_send(wr + 1, &r.mr, 0..size, 2)?;
                    poll_exact(&r.cq, wr + 1)?;
                }
                let crc = read_crc_mr(&r.mr, 0, size)?;
                send_done(&mut writer, crc, (size as u64) * ((warmup + iters) as u64))?;
            }
            ControlReq::RdmaDuplexWrite {
                size,
                iters,
                peer_rkey,
                report_transfer_completion,
                inflight,
            } => {
                let r = rdma_state
                    .as_mut()
                    .ok_or_else(|| anyhow::anyhow!("RDMA not initialized"))?;
                r.remote_rkey = peer_rkey;
                let needed = size
                    .checked_mul(2)
                    .ok_or_else(|| anyhow::anyhow!("RDMA duplex size overflow"))?;
                ensure!(needed <= r.mr.len(), "MR must hold send + recv halves");
                write_pattern_mr(&r.mr, 0, size, 0x3C)?;
                send_json(&mut writer, &ControlResp::Ready)?;
                // Wait for the initiator's starting counters before sending any payload.
                ensure!(
                    matches!(recv_json(&mut reader)?, ControlReq::RdmaDuplexStart),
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
                    matches!(recv_json(&mut reader)?, ControlReq::RdmaDuplexFinish),
                    "expected RDMA duplex finish"
                );
                let bytes = (size as u64) * (iters as u64);
                if report_transfer_completion {
                    send_json(&mut writer, &ControlResp::RdmaDuplexTransferred { bytes })?;
                    continue;
                }
                let crc = read_crc_mr(&r.mr, size, size)?;
                send_done(&mut writer, crc, bytes)?;
            }
            ControlReq::AllReduceTcp {
                elems,
                warmup,
                iters,
            } => {
                let bytes = elems
                    .checked_mul(4)
                    .ok_or_else(|| anyhow::anyhow!("AllReduce size overflow"))?;
                ensure!(bytes <= MAX_BENCH_BYTES, "AllReduce size exceeds limit");
                ensure!(
                    warmup.checked_add(iters).is_some(),
                    "AllReduce iteration overflow"
                );
                let local_vals = vec![2.0f32; elems];
                let send_bytes: Vec<u8> = local_vals.iter().flat_map(|v| v.to_le_bytes()).collect();
                let mut recv_bytes = vec![0u8; bytes];
                let mut out_vals = vec![0.0f32; elems];
                send_json(&mut writer, &ControlResp::Ready)?;
                let mut data = accept_data(&data_listener, peer_ip)?;
                for _ in 0..(warmup + iters) {
                    tcp_allreduce_round(
                        &mut data,
                        &send_bytes,
                        &mut recv_bytes,
                        &local_vals,
                        &mut out_vals,
                    )?;
                }
                ensure!(
                    out_vals.iter().all(|&v| (v - 3.0).abs() < 1e-6),
                    "TCP AllReduce numerical mismatch"
                );
                send_done(&mut writer, 0, bytes as u64)?;
            }
            ControlReq::AllReduceRdma {
                elems,
                warmup,
                iters,
                peer_rkey,
            } => {
                let r = rdma_state
                    .as_mut()
                    .ok_or_else(|| anyhow::anyhow!("RDMA not initialized"))?;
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
                send_json(&mut writer, &ControlResp::Ready)?;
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
                send_done(&mut writer, 0, bytes as u64)?;
            }
            ControlReq::RdmaSendUni {
                size,
                iters,
                verify,
            } => {
                let r = rdma_state
                    .as_ref()
                    .ok_or_else(|| anyhow::anyhow!("RDMA not initialized"))?;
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
                send_json(&mut writer, &ControlResp::Ready)?;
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
                send_done(&mut writer, crc32, (size as u64) * (iters as u64))?;
            }
            ControlReq::RdmaMixed {
                bulk_size,
                lat_size,
                lat_iters,
                peer_rkey,
                ..
            } => {
                let r = rdma_state
                    .as_mut()
                    .ok_or_else(|| anyhow::anyhow!("RDMA not initialized"))?;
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
                send_json(&mut writer, &ControlResp::Ready)?;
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
                send_done(&mut writer, crc, bulk_size as u64)?;
            }
            ControlReq::RdmaIdleWake { size, iters, .. } => {
                let r = rdma_state
                    .as_ref()
                    .ok_or_else(|| anyhow::anyhow!("RDMA not initialized"))?;
                ensure!(iters > 0, "idle-wake iteration count must be positive");
                ensure!(size <= r.mr.len(), "size exceeds server MR");
                for i in 0..iters {
                    let wr = 110_000 + (i as u64) * 2;
                    r.qp.post_recv(wr, &r.mr, 0..size, 1)?;
                    if i == 0 {
                        send_json(&mut writer, &ControlResp::Ready)?;
                    }
                    let wc =
                        r.cq.poll_blocking_idle(Duration::ZERO, Some(Duration::from_secs(30)))?;
                    ensure!(
                        wc.status == WcStatus::Success
                            && wc.wr_id == wr
                            && wc.opcode == WcOpcode::Recv,
                        "idle-wake server recv failed: {wc:?}"
                    );
                    r.qp.post_send(wr + 1, &r.mr, 0..size, 2)?;
                    poll_exact(&r.cq, wr + 1)?;
                }
                let crc = read_crc_mr(&r.mr, 0, size)?;
                send_done(&mut writer, crc, (size as u64) * (iters as u64))?;
            }
            ControlReq::RdmaVerify {
                max_size,
                peer_rkey,
            } => {
                let r = rdma_state
                    .as_mut()
                    .ok_or_else(|| anyhow::anyhow!("RDMA not initialized"))?;
                r.remote_rkey = peer_rkey;
                let cap = max_size.min(r.mr.len() / 2);
                let sizes: Vec<usize> = VERIFY_BOUNDARY_SIZES
                    .iter()
                    .copied()
                    .filter(|&s| s <= cap)
                    .collect();
                ensure!(!sizes.is_empty(), "MR too small for verify boundaries");
                send_json(&mut writer, &ControlResp::Ready)?;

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
                        wc.opcode == WcOpcode::RecvRdmaWithImm
                            && wc.has_imm
                            && wc.tag_or_imm == expected_imm,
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

                send_done(&mut writer, imm_crc, total_bytes)?;
            }
            ControlReq::Hello { .. } => {
                send_json(
                    &mut writer,
                    &ControlResp::Error {
                        message: "duplicate Hello".into(),
                    },
                )?;
            }
            ControlReq::RdmaDuplexStart | ControlReq::RdmaDuplexFinish => {
                anyhow::bail!("unexpected RDMA duplex barrier");
            }
        }
    }
    Ok(())
}
