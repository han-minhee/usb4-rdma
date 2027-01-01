use anyhow::{Result, ensure};
use proto::ControlReq;
use stats::{AllReduceResult, LatencyResult};
use std::{
    io::{Read, Write},
    time::{Duration, Instant},
};
use usb4_rdma_core::{WcOpcode, WcStatus};
use usb4_stream_hal::memory::{DUAL_STRIPE_THRESHOLD, StripeSchedule};

use super::super::*;
use super::ClientSession;

/// Maximum number of concurrent 64 KiB plain `RDMA_WRITE` chunks posted
/// before draining completions (protocol pipelines up to 16 plain writes).
const STRIPE_INFLIGHT_CHUNKS: usize = 16;

/// Striped AllReduce round for payloads `>= DUAL_STRIPE_THRESHOLD` (1 MiB).
///
/// Splits the contiguous `[0..bytes)` write into deterministic 64 KiB chunks.
/// Prefix chunks are posted as plain `RDMA_WRITE` operations (pipelined up to
/// `STRIPE_INFLIGHT_CHUNKS`), and the tail chunk carries the single
/// `RDMA_WRITE_WITH_IMM` notification. Because the benchmark session exposes a
/// single `RdmaPeer` QP, `chunk.link` is advisory here (all chunks post to the
/// session QP); true per-link QP striping requires multi-QP support in the daemon.
/// The wire protocol and server receive contract remain unchanged.
fn rdma_allreduce_round_striped(
    r: &RdmaPeer,
    round: usize,
    base_wr: u64,
    bytes: usize,
    imm: u64,
    local_vals: &[f32],
    out_vals: &mut [f32],
) -> Result<usize> {
    let needed = bytes
        .checked_mul(3)
        .ok_or_else(|| anyhow::anyhow!("AllReduce buffer size overflow"))?;
    ensure!(
        needed <= r.mr.len(),
        "MR must hold send + double-buffered recv halves"
    );
    let schedule = StripeSchedule::new(bytes, 2);
    let chunk_count = schedule.chunk_count();
    ensure!(
        chunk_count > 0,
        "striped AllReduce needs at least one chunk"
    );
    let recv_off = bytes + (round % 2) * bytes;
    let remote_base = recv_off as u64;

    r.qp.post_recv(base_wr, &r.dummy_mr, 0..16, 0)?;

    // Prefix chunks use plain RDMA_WRITE so the server receives no intermediate
    // immediate completions; keep the pipeline saturated and only drain when
    // `STRIPE_INFLIGHT_CHUNKS` writes are outstanding, then immediately post the
    // tail RDMA_WRITE_WITH_IMM so all 16 chunks of a 1 MiB AR fly in one burst.
    // The peer runs its round concurrently, so its RecvRdmaWithImm may arrive
    // while prefix writes are draining.
    let prefix_chunks = chunk_count - 1;
    let tail_wr = base_wr + 1 + prefix_chunks as u64;
    let mut completed_writes = 0usize;
    let mut got_recv = false;
    let mut in_flight = 0usize;
    for idx in 0..prefix_chunks {
        while in_flight >= STRIPE_INFLIGHT_CHUNKS {
            let wc = r.cq.poll_blocking(Duration::from_secs(30))?;
            ensure!(
                wc.status == WcStatus::Success,
                "RDMA striped AllReduce prefix error: {wc:?}"
            );
            match wc.opcode {
                WcOpcode::RdmaWrite => {
                    in_flight -= 1;
                    completed_writes += 1;
                }
                WcOpcode::RecvRdmaWithImm if !got_recv => {
                    got_recv = true;
                }
                other => anyhow::bail!("unexpected striped prefix opcode: {other:?}"),
            }
        }
        let chunk = schedule
            .chunk_at(idx)
            .ok_or_else(|| anyhow::anyhow!("missing stripe chunk {idx}"))?;
        r.qp.post_rdma_write(
            base_wr + 1 + idx as u64,
            &r.mr,
            chunk.offset..(chunk.offset + chunk.len),
            r.remote_rkey,
            remote_base + chunk.offset as u64,
        )?;
        in_flight += 1;
    }

    // Wait for one slot if prefix filled the pipeline window.
    while in_flight >= STRIPE_INFLIGHT_CHUNKS {
        let wc = r.cq.poll_blocking(Duration::from_secs(30))?;
        ensure!(
            wc.status == WcStatus::Success,
            "RDMA striped AllReduce prefix error: {wc:?}"
        );
        match wc.opcode {
            WcOpcode::RdmaWrite => {
                in_flight -= 1;
                completed_writes += 1;
            }
            WcOpcode::RecvRdmaWithImm if !got_recv => {
                got_recv = true;
            }
            other => anyhow::bail!("unexpected striped prefix opcode: {other:?}"),
        }
    }

    // Tail chunk carries the single immediate notification for this round.
    let tail = schedule
        .last_chunk()
        .ok_or_else(|| anyhow::anyhow!("missing striped AllReduce tail chunk"))?;
    r.qp.post_rdma_write_imm(
        tail_wr,
        &r.mr,
        tail.offset..(tail.offset + tail.len),
        r.remote_rkey,
        remote_base + tail.offset as u64,
        imm,
    )?;

    let mut got_tail_send = false;
    while completed_writes < prefix_chunks || !got_tail_send || !got_recv {
        let wc = r.cq.poll_blocking(Duration::from_secs(30))?;
        ensure!(
            wc.status == WcStatus::Success,
            "RDMA striped AllReduce error: {wc:?}"
        );
        match wc.opcode {
            WcOpcode::RdmaWrite => {
                if wc.wr_id == tail_wr {
                    got_tail_send = true;
                } else {
                    completed_writes += 1;
                }
            }
            WcOpcode::RecvRdmaWithImm if !got_recv => got_recv = true,
            other => anyhow::bail!("unexpected opcode {other:?}"),
        }
    }

    // SAFETY: completion of RecvRdmaWithImm plus all prefix send completions guarantees
    // the full remote write landed in the shared MR before this read; `bytes * 3 <= r.mr.len()`.
    let recv_slice = unsafe { std::slice::from_raw_parts(r.mr.as_ptr().add(recv_off), bytes) };
    sum_f32_le_slice(local_vals, recv_slice, out_vals);
    Ok(chunk_count)
}

impl ClientSession<'_> {
    pub(super) fn run_latency_suite(&mut self) -> Result<()> {
        let warmup = self.opts.warmup;
        let lat_iters = self.opts.lat_iters;
        for &size in self.opts.lat_sizes {
            if self.want_tcp {
                self.req_ready(&ControlReq::TcpPingPong {
                    size,
                    warmup,
                    iters: lat_iters,
                })?;
                let mut data = self.connect_data()?;
                let mut tx = vec![0u8; size];
                fill_pattern(&mut tx, 0x11);
                let mut rx = vec![0u8; size];
                let mut samples = Vec::with_capacity(lat_iters);
                for i in 0..(warmup + lat_iters) {
                    let t0 = Instant::now();
                    data.write_all(&tx)?;
                    data.read_exact(&mut rx)?;
                    let half_us = t0.elapsed().as_secs_f64() * 1e6 / 2.0;
                    if i >= warmup {
                        samples.push(half_us);
                    }
                }
                ensure!(rx == tx, "TCP ping-pong payload mismatch");
                let _ = self.recv_done()?;
                self.report.latency.push(LatencyResult::from_samples(
                    "ethernet",
                    "tcp_pingpong",
                    size,
                    lat_iters,
                    &mut samples,
                    (0, 0),
                ));
            }

            if self.rdma.is_some() {
                // One-sided RDMA_WRITE latency (full hardware completion RTT, zero server involvement)
                let expected_crc = {
                    let r = self.rdma()?;
                    write_pattern_mr(&r.mr, 0, size, 0x22)?
                };
                let (mut samples, delta) = {
                    let r = self.rdma()?;
                    let start = rdma_counters(r)?;
                    let mut samples = Vec::with_capacity(lat_iters);
                    for i in 0..(warmup + lat_iters) {
                        let wr = 1000 + i as u64;
                        let t0 = Instant::now();
                        r.qp.post_rdma_write(wr, &r.mr, 0..size, r.remote_rkey, 0)?;
                        poll_exact(&r.cq, wr)?;
                        if i >= warmup {
                            samples.push(t0.elapsed().as_secs_f64() * 1e6);
                        }
                    }
                    (samples, rdma_delta(r, start)?)
                };
                let (crc32, _) = self.req_done(&ControlReq::RdmaVerifyCrc { offset: 0, size })?;
                ensure!(crc32 == expected_crc, "RDMA_WRITE CRC mismatch");
                self.report.latency.push(LatencyResult::from_samples(
                    "usb4-rdma",
                    "rdma_write",
                    size,
                    lat_iters,
                    &mut samples,
                    delta,
                ));

                // One-sided RDMA_READ latency (zero server involvement)
                let (expected_read_crc, _) =
                    self.req_done(&ControlReq::RdmaPreparePattern { size, seed: 0x44 })?;
                let (mut samples, delta) = {
                    let r = self.rdma()?;
                    let start = rdma_counters(r)?;
                    let mut samples = Vec::with_capacity(lat_iters);
                    for i in 0..(warmup + lat_iters) {
                        let wr = 2000 + i as u64;
                        let t0 = Instant::now();
                        r.qp.post_rdma_read(wr, &r.mr, 0..size, r.remote_rkey, 0)?;
                        poll_exact(&r.cq, wr)?;
                        if i >= warmup {
                            samples.push(t0.elapsed().as_secs_f64() * 1e6);
                        }
                    }
                    let delta = rdma_delta(r, start)?;
                    ensure!(
                        read_crc_mr(&r.mr, 0, size)? == expected_read_crc,
                        "RDMA_READ CRC mismatch"
                    );
                    (samples, delta)
                };
                self.report.latency.push(LatencyResult::from_samples(
                    "usb4-rdma",
                    "rdma_read",
                    size,
                    lat_iters,
                    &mut samples,
                    delta,
                ));

                // Two-sided SEND/RECV ping-pong (half-RTT)
                let expected_echo_crc = {
                    let r = self.rdma()?;
                    ensure!(
                        size.checked_mul(2).is_some_and(|n| n <= r.mr.len()),
                        "MR must hold disjoint send + recv buffers for send/recv ping-pong"
                    );
                    write_pattern_mr(&r.mr, 0, size, 0x33)?
                };
                self.req_ready(&ControlReq::RdmaSendPingPong {
                    size,
                    warmup,
                    iters: lat_iters,
                })?;
                let (mut samples, delta) = {
                    let r = self.rdma()?;
                    let start = rdma_counters(r)?;
                    let mut samples = Vec::with_capacity(lat_iters);
                    for i in 0..(warmup + lat_iters) {
                        let wr = 3000 + (i as u64) * 2;
                        r.qp.post_recv(wr + 1, &r.mr, size..(size * 2), 2)?;
                        let t0 = Instant::now();
                        r.qp.post_send(wr, &r.mr, 0..size, 1)?;
                        poll_send_recv(&r.cq, wr, wr + 1, false, "send_recv latency")?;
                        if i >= warmup {
                            samples.push(t0.elapsed().as_secs_f64() * 1e6 / 2.0);
                        }
                    }
                    let delta = rdma_delta(r, start)?;
                    ensure!(
                        read_crc_mr(&r.mr, size, size)? == expected_echo_crc,
                        "RDMA SEND/RECV echo CRC mismatch"
                    );
                    (samples, delta)
                };
                let _ = self.recv_done()?;
                self.report.latency.push(LatencyResult::from_samples(
                    "usb4-rdma",
                    "rdma_send_recv",
                    size,
                    lat_iters,
                    &mut samples,
                    delta,
                ));
            }
        }
        Ok(())
    }

    pub(super) fn run_allreduce_suite(&mut self) -> Result<()> {
        let ar_iters = 20usize;
        let ar_warmup = 4usize;
        for &elems in self.opts.allreduce_elems {
            let bytes = elems * 4;
            let local_vals = vec![1.0f32; elems];
            let send_bytes: Vec<u8> = local_vals.iter().flat_map(|v| v.to_le_bytes()).collect();
            let mut recv_bytes = vec![0u8; bytes];
            let mut out_vals = vec![0.0f32; elems];

            if self.want_tcp {
                self.req_ready(&ControlReq::AllReduceTcp {
                    elems,
                    warmup: ar_warmup,
                    iters: ar_iters,
                })?;
                let mut data = self.connect_data()?;
                let mut samples = Vec::with_capacity(ar_iters);
                for i in 0..(ar_warmup + ar_iters) {
                    let t0 = Instant::now();
                    tcp_allreduce_round(
                        &mut data,
                        &send_bytes,
                        &mut recv_bytes,
                        &local_vals,
                        &mut out_vals,
                    )?;
                    if i >= ar_warmup {
                        samples.push(t0.elapsed().as_secs_f64() * 1e6);
                    }
                }
                ensure!(
                    out_vals.iter().all(|&v| (v - 3.0).abs() < 1e-6),
                    "TCP AllReduce client mismatch"
                );
                let _ = self.recv_done()?;
                self.report.allreduce.push(AllReduceResult::from_samples(
                    "ethernet",
                    elems,
                    bytes,
                    ar_iters,
                    &mut samples,
                    (0, 0),
                ));
            }

            if self.rdma.is_some() {
                let peer_rkey = {
                    let r = self.rdma()?;
                    r.mr.write_bytes(0, &send_bytes)?;
                    r.mr.rkey()
                };
                self.req_ready(&ControlReq::AllReduceRdma {
                    elems,
                    warmup: ar_warmup,
                    iters: ar_iters,
                    peer_rkey,
                })?;
                let (mut samples, delta) = {
                    let r = self.rdma()?;
                    let start = rdma_counters(r)?;
                    let expected_chunks = StripeSchedule::new(bytes, 2).chunk_count();
                    let mut total_chunks = 0usize;
                    let mut samples = Vec::with_capacity(ar_iters);
                    for i in 0..(ar_warmup + ar_iters) {
                        let t0 = Instant::now();
                        // Distinguish WIDs across rounds with a wide stride so striped
                        // chunk wr_ids never collide with the next iteration.
                        let wr_base = 60_000 + (i as u64) * 1_000_000;
                        if bytes >= DUAL_STRIPE_THRESHOLD {
                            let chunks = rdma_allreduce_round_striped(
                                r,
                                i,
                                wr_base,
                                bytes,
                                i as u64,
                                &local_vals,
                                &mut out_vals,
                            )?;
                            ensure!(
                                chunks == expected_chunks,
                                "striped AllReduce chunk count mismatch"
                            );
                            total_chunks += chunks;
                        } else {
                            rdma_allreduce_round(
                                r,
                                i,
                                wr_base,
                                bytes,
                                i as u64,
                                &local_vals,
                                &mut out_vals,
                            )?;
                            total_chunks += 1;
                        }
                        if i >= ar_warmup {
                            samples.push(t0.elapsed().as_secs_f64() * 1e6);
                        }
                    }
                    ensure!(total_chunks > 0, "AllReduce processed zero chunks");
                    ensure!(
                        out_vals.iter().all(|&v| (v - 3.0).abs() < 1e-6),
                        "RDMA AllReduce client mismatch"
                    );
                    (samples, rdma_delta(r, start)?)
                };
                let _ = self.recv_done()?;
                self.report.allreduce.push(AllReduceResult::from_samples(
                    "usb4-rdma",
                    elems,
                    bytes,
                    ar_iters,
                    &mut samples,
                    delta,
                ));
            }
        }
        Ok(())
    }
}
