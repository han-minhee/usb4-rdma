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
use super::helpers::*;
#[allow(unused_imports)]
use super::server::*;
#[allow(unused_imports)]
use super::*;

pub(super) struct ClientOpts<'a> {
    pub(super) peer: &'a str,
    pub(super) rdma_socket: Option<&'a PathBuf>,
    pub(super) suite: Suite,
    pub(super) only: TransportSelect,
    pub(super) lat_sizes: &'a [usize],
    pub(super) bw_sizes: &'a [usize],
    pub(super) allreduce_elems: &'a [usize],
    pub(super) lat_iters: usize,
    pub(super) warmup: usize,
    pub(super) bw_total_bytes: u64,
    pub(super) mr_bytes: usize,
    pub(super) inflight: usize,
    pub(super) mixed_bulk_size: usize,
    pub(super) mixed_lat_sizes: &'a [usize],
    pub(super) idle_ms: u64,
    pub(super) json_out: Option<&'a PathBuf>,
}

pub(super) struct ClientSession<'a> {
    pub(super) writer: TcpStream,
    pub(super) reader: BufReader<TcpStream>,
    pub(super) data_addr: SocketAddr,
    pub(super) rdma: Option<RdmaPeer>,
    pub(super) want_tcp: bool,
    pub(super) report: BenchReport,
    pub(super) opts: &'a ClientOpts<'a>,
}

impl ClientSession<'_> {
    pub(super) fn req_ready(&mut self, req: &ControlReq) -> Result<()> {
        send_json(&mut self.writer, req)?;
        ensure!(matches!(recv_json(&mut self.reader)?, ControlResp::Ready));
        Ok(())
    }

    pub(super) fn recv_done(&mut self) -> Result<(u32, u64)> {
        match recv_json(&mut self.reader)? {
            ControlResp::Done { crc32, bytes } => Ok((crc32, bytes)),
            other => anyhow::bail!("expected Done, got {other:?}"),
        }
    }

    pub(super) fn req_done(&mut self, req: &ControlReq) -> Result<(u32, u64)> {
        send_json(&mut self.writer, req)?;
        self.recv_done()
    }

    pub(super) fn connect_data(&self) -> Result<TcpStream> {
        let stream = TcpStream::connect(self.data_addr)?;
        setup_tcp_stream(&stream)?;
        Ok(stream)
    }

    pub(super) fn rdma(&self) -> Result<&RdmaPeer> {
        self.rdma
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("RDMA not initialized"))
    }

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

    pub(super) fn run_bandwidth_suite(&mut self) -> Result<()> {
        let bw_total_bytes = self.opts.bw_total_bytes;
        let inflight = self.opts.inflight;
        for &size in self.opts.bw_sizes {
            let iters = (bw_total_bytes / (size as u64)).clamp(4, 2048) as usize;
            let total_bytes = (size as u64) * (iters as u64);

            if self.want_tcp {
                // Unidirectional TCP
                self.req_ready(&ControlReq::TcpUniRecv { size, iters })?;
                let mut data = self.connect_data()?;
                let mut buf = vec![0u8; size];
                fill_pattern(&mut buf, 0x77);
                let expected_crc = crc32fast::hash(&buf);
                let t0 = Instant::now();
                for _ in 0..iters {
                    data.write_all(&buf)?;
                }
                let mut ack = [0u8; 1];
                data.read_exact(&mut ack)?;
                let elapsed = t0.elapsed().as_secs_f64();
                let (verified_crc32, _) = self.recv_done()?;
                ensure!(verified_crc32 == expected_crc, "TCP uni CRC mismatch");
                self.report.bandwidth.push(BandwidthResult::from_transfer(
                    "ethernet",
                    "tcp_uni",
                    size,
                    iters,
                    total_bytes,
                    elapsed,
                    verified_crc32,
                    None,
                    None,
                    (0, 0),
                ));

                // Full-duplex TCP
                self.req_ready(&ControlReq::TcpDuplex { size, iters })?;
                let mut rx = self.connect_data()?;
                let mut tx = rx.try_clone()?;
                let mut recv_buf = vec![0u8; size];
                let t0 = Instant::now();
                std::thread::scope(|s| -> Result<()> {
                    let sender = s.spawn(move || -> Result<()> {
                        for _ in 0..iters {
                            tx.write_all(&buf)?;
                        }
                        Ok(())
                    });
                    for _ in 0..iters {
                        rx.read_exact(&mut recv_buf)?;
                    }
                    sender.join().expect("tcp duplex sender")?;
                    Ok(())
                })?;
                let elapsed = t0.elapsed().as_secs_f64();
                let (server_crc, _) = self.recv_done()?;
                let mut expected_peer = vec![0u8; size];
                fill_pattern(&mut expected_peer, 0x5A);
                ensure!(
                    recv_buf == expected_peer,
                    "TCP duplex client received payload mismatch"
                );
                ensure!(server_crc == expected_crc, "TCP duplex server CRC mismatch");
                self.report.bandwidth.push(BandwidthResult::from_transfer(
                    "ethernet",
                    "tcp_duplex",
                    size,
                    iters,
                    total_bytes * 2,
                    elapsed,
                    crc32fast::hash(&recv_buf),
                    None,
                    None,
                    (0, 0),
                ));
            }

            if self.rdma.is_some() {
                let depth = inflight.max(1);
                // Unidirectional one-sided RDMA_WRITE
                let (expected_crc, elapsed, delta) = {
                    let r = self.rdma()?;
                    let expected_crc = write_pattern_mr(&r.mr, 0, size, 0x88)?;
                    r.qp.post_rdma_write(3999, &r.mr, 0..size, r.remote_rkey, 0)?;
                    poll_exact(&r.cq, 3999)?;
                    let start = rdma_counters(r)?;
                    let t0 = Instant::now();
                    drive_pipelined_cq(
                        &r.cq,
                        iters,
                        depth,
                        |posted| {
                            r.qp.post_rdma_write(
                                4000 + posted as u64,
                                &r.mr,
                                0..size,
                                r.remote_rkey,
                                0,
                            )?;
                            Ok(())
                        },
                        |wc| {
                            ensure!(wc.status == WcStatus::Success, "RDMA_WRITE error: {wc:?}");
                            Ok(())
                        },
                    )?;
                    let elapsed = t0.elapsed().as_secs_f64();
                    (expected_crc, elapsed, rdma_delta(r, start)?)
                };
                let (verified_crc32, _) =
                    self.req_done(&ControlReq::RdmaVerifyCrc { offset: 0, size })?;
                ensure!(verified_crc32 == expected_crc, "RDMA_WRITE bw CRC mismatch");
                ensure!(
                    delta.0 >= total_bytes,
                    "USB4 RDMA tx_payload_bytes did not account for transfer: delta={} expected>={}",
                    delta.0,
                    total_bytes
                );
                self.report.bandwidth.push(BandwidthResult::from_transfer(
                    "usb4-rdma",
                    "rdma_write_uni",
                    size,
                    iters,
                    total_bytes,
                    elapsed,
                    verified_crc32,
                    None,
                    Some(inflight),
                    delta,
                ));

                // Unidirectional one-sided RDMA_READ
                let (elapsed, verified_crc32, delta) = {
                    let r = self.rdma()?;
                    let read_slots = depth.min(r.mr.len() / size.max(1)).max(1);
                    r.qp.post_rdma_read(4999, &r.mr, 0..size, r.remote_rkey, 0)?;
                    poll_exact(&r.cq, 4999)?;
                    let start = rdma_counters(r)?;
                    let t0 = Instant::now();
                    drive_pipelined_cq(
                        &r.cq,
                        iters,
                        read_slots,
                        |posted| {
                            let off = (posted % read_slots) * size;
                            r.qp.post_rdma_read(
                                5000 + posted as u64,
                                &r.mr,
                                off..(off + size),
                                r.remote_rkey,
                                0,
                            )?;
                            Ok(())
                        },
                        |wc| {
                            ensure!(wc.status == WcStatus::Success, "RDMA_READ error: {wc:?}");
                            Ok(())
                        },
                    )?;
                    let elapsed = t0.elapsed().as_secs_f64();
                    let delta = rdma_delta(r, start)?;
                    let verified_crc32 = read_crc_mr(&r.mr, 0, size)?;
                    ensure!(verified_crc32 == expected_crc, "RDMA_READ bw CRC mismatch");
                    ensure!(
                        delta.1 >= total_bytes,
                        "USB4 RDMA rx_payload_bytes did not account for transfer"
                    );
                    (elapsed, verified_crc32, delta)
                };
                self.report.bandwidth.push(BandwidthResult::from_transfer(
                    "usb4-rdma",
                    "rdma_read_uni",
                    size,
                    iters,
                    total_bytes,
                    elapsed,
                    verified_crc32,
                    None,
                    Some(inflight),
                    delta,
                ));

                // Simultaneous full-duplex RDMA_WRITE (both nodes write to peer's upper half)
                let (mr_len, mr_rkey) = {
                    let r = self.rdma()?;
                    (r.mr.len(), r.mr.rkey())
                };
                if size * 2 <= mr_len {
                    self.req_ready(&ControlReq::RdmaDuplexWrite {
                        size,
                        iters,
                        peer_rkey: mr_rkey,
                        report_transfer_completion: true,
                        inflight: depth,
                    })?;
                    let start = rdma_counters(self.rdma()?)?;
                    let t0 = Instant::now();
                    send_json(&mut self.writer, &ControlReq::RdmaDuplexStart)?;
                    {
                        let r = self.rdma()?;
                        drive_pipelined_cq(
                            &r.cq,
                            iters,
                            depth,
                            |posted| {
                                r.qp.post_rdma_write(
                                    6000 + posted as u64,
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
                                    "RDMA duplex error: {wc:?}"
                                );
                                Ok(())
                            },
                        )?;
                    }
                    send_json(&mut self.writer, &ControlReq::RdmaDuplexFinish)?;
                    let completion: ControlResp = recv_json(&mut self.reader)?;
                    let elapsed = t0.elapsed().as_secs_f64();
                    let delta = rdma_delta(self.rdma()?, start)?;
                    let (server_crc, server_bytes, duplex_timing) = match completion {
                        ControlResp::RdmaDuplexTransferred { bytes } => {
                            let (crc32, done_bytes) =
                                self.req_done(&ControlReq::RdmaVerifyCrc { offset: size, size })?;
                            ensure!(
                                done_bytes == size as u64,
                                "unexpected duplex CRC byte count: {done_bytes}"
                            );
                            (crc32, bytes, DuplexTiming::TransferCompletion)
                        }
                        ControlResp::Done { crc32, bytes } => {
                            (crc32, bytes, DuplexTiming::TransferAndRemoteCrc)
                        }
                        other => anyhow::bail!("expected duplex completion, got {other:?}"),
                    };
                    ensure!(
                        server_crc == expected_crc,
                        "RDMA duplex responder CRC mismatch"
                    );
                    let mut check = vec![0u8; size];
                    fill_pattern(&mut check, 0x3C);
                    let expected_peer_crc = crc32fast::hash(&check);
                    ensure!(
                        read_crc_mr(&self.rdma()?.mr, size, size)? == expected_peer_crc,
                        "RDMA duplex initiator CRC mismatch"
                    );
                    ensure!(
                        server_bytes == total_bytes
                            && delta.0 >= total_bytes
                            && delta.1 >= total_bytes,
                        "RDMA duplex byte mismatch: responder={server_bytes} tx={} rx={} expected={total_bytes}",
                        delta.0,
                        delta.1,
                    );
                    self.report.bandwidth.push(BandwidthResult::from_transfer(
                        "usb4-rdma",
                        "rdma_duplex",
                        size,
                        iters,
                        total_bytes * 2,
                        elapsed,
                        server_crc,
                        Some(duplex_timing),
                        Some(inflight),
                        delta,
                    ));
                }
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
                    let mut samples = Vec::with_capacity(ar_iters);
                    for i in 0..(ar_warmup + ar_iters) {
                        let t0 = Instant::now();
                        rdma_allreduce_round(
                            r,
                            i,
                            60_000 + (i as u64) * 2,
                            bytes,
                            i as u64,
                            &local_vals,
                            &mut out_vals,
                        )?;
                        if i >= ar_warmup {
                            samples.push(t0.elapsed().as_secs_f64() * 1e6);
                        }
                    }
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

    pub(super) fn run_send_bw_suite(&mut self) -> Result<()> {
        let bw_total_bytes = self.opts.bw_total_bytes;
        let inflight = self.opts.inflight;
        for &size in self.opts.bw_sizes {
            let expected_crc = {
                let r = self.rdma()?;
                ensure!(
                    size <= r.mr.len().min(r.remote_mr_len),
                    "send-bw size {size} exceeds MR bounds"
                );
                write_pattern_mr(&r.mr, 0, size, 0x93)?
            };
            let iters = (bw_total_bytes / (size as u64)).clamp(4, 2048) as usize;
            let total_bytes = (size as u64) * (iters as u64);
            self.req_ready(&ControlReq::RdmaSendUni {
                size,
                iters,
                verify: true,
            })?;
            let depth = inflight.min(16).min(iters.max(1));
            let (elapsed, delta) = {
                let r = self.rdma()?;
                let start = rdma_counters(r)?;
                let t0 = Instant::now();
                drive_pipelined_cq(
                    &r.cq,
                    iters,
                    depth,
                    |posted| {
                        r.qp.post_send(85_000 + posted as u64, &r.mr, 0..size, posted as u64 + 1)?;
                        Ok(())
                    },
                    |wc| {
                        ensure!(
                            wc.status == WcStatus::Success
                                && wc.opcode == WcOpcode::Send
                                && wc.wr_id >= 85_000
                                && wc.wr_id < 85_000 + iters as u64,
                            "unexpected send-bw completion: {wc:?}"
                        );
                        Ok(())
                    },
                )?;
                (t0.elapsed().as_secs_f64(), rdma_delta(r, start)?)
            };
            let (verified_crc32, bytes) = self.recv_done()?;
            ensure!(
                bytes == total_bytes,
                "RDMA send-bw byte mismatch: server={bytes} expected={total_bytes}"
            );
            ensure!(verified_crc32 == expected_crc, "RDMA_SEND bw CRC mismatch");
            self.report.bandwidth.push(BandwidthResult::from_transfer(
                "usb4-rdma",
                "rdma_send_uni",
                size,
                iters,
                total_bytes,
                elapsed,
                verified_crc32,
                None,
                Some(depth),
                delta,
            ));
        }
        Ok(())
    }

    pub(super) fn run_mixed_suite(&mut self) -> Result<()> {
        let mixed_bulk_size = self.opts.mixed_bulk_size;
        let warmup = self.opts.warmup;
        let lat_iters = self.opts.lat_iters;
        let inflight = self.opts.inflight;
        for &lat_size in self.opts.mixed_lat_sizes {
            let (expected_bulk_crc, peer_rkey) = {
                let r = self.rdma()?;
                ensure!(
                    mixed_bulk_size + lat_size <= r.mr.len().min(r.remote_mr_len),
                    "mixed bulk+lat size ({}+{}) exceeds MR",
                    mixed_bulk_size,
                    lat_size
                );
                let expected_bulk_crc = write_pattern_mr(&r.mr, 0, mixed_bulk_size, 0x6D)?;
                write_pattern_mr(&r.mr, mixed_bulk_size, lat_size, 0x22)?;
                (expected_bulk_crc, r.mr.rkey())
            };

            let min_bulk_iters = 8usize;
            let total_lat_iters = warmup + lat_iters;
            self.req_ready(&ControlReq::RdmaMixed {
                bulk_size: mixed_bulk_size,
                bulk_iters: min_bulk_iters,
                lat_size,
                lat_iters: total_lat_iters,
                peer_rkey,
            })?;

            let ((bulk_done, bulk_secs), mut samples, delta) = {
                let r = self.rdma()?;
                let server_handle = r
                    .server_handle
                    .as_ref()
                    .ok_or_else(|| anyhow::anyhow!("missing server handle"))?;
                let lat_cq = r.ctx.create_cq()?;
                let lat_qp = r.pd.connect(server_handle, &lat_cq, &lat_cq)?;
                let lat_mr = r.pd.alloc_mr(
                    lat_size.max(64),
                    AccessFlags::LOCAL_READ | AccessFlags::LOCAL_WRITE,
                )?;
                write_pattern_mr(&lat_mr, 0, lat_size, 0x22)?;
                let start = rdma_counters(r)?;
                let stop_bulk = AtomicBool::new(false);
                let bulk_started = AtomicBool::new(false);
                let bulk_depth = inflight.clamp(1, 32);

                let ((bulk_done, bulk_secs), samples) = std::thread::scope(|s| -> Result<_> {
                    let lat_qp_ref = &lat_qp;
                    let lat_cq_ref = &lat_cq;
                    let stop_ref = &stop_bulk;
                    let started_ref = &bulk_started;
                    let lat_handle = s.spawn(move || -> Result<(Vec<f64>, OwnedMr)> {
                        struct StopOnDrop<'a>(&'a AtomicBool);
                        impl Drop for StopOnDrop<'_> {
                            fn drop(&mut self) {
                                self.0.store(true, Ordering::Release);
                            }
                        }
                        let _stop_guard = StopOnDrop(stop_ref);
                        while !started_ref.load(Ordering::Acquire) {
                            std::hint::spin_loop();
                        }
                        let mut samples = Vec::with_capacity(lat_iters);
                        for i in 0..total_lat_iters {
                            let wr = 108_000 + (i as u64) * 2;
                            lat_qp_ref.post_recv(wr, &lat_mr, 0..lat_size, 2)?;
                            let t0 = Instant::now();
                            lat_qp_ref.post_send(wr + 1, &lat_mr, 0..lat_size, 1)?;
                            poll_send_recv(lat_cq_ref, wr + 1, wr, false, "mixed latency")?;
                            if i >= warmup {
                                samples.push(t0.elapsed().as_secs_f64() * 1e6 / 2.0);
                            }
                        }
                        Ok((samples, lat_mr))
                    });

                    let bulk_res = (|| -> Result<(usize, f64)> {
                        let bt0 = Instant::now();
                        let mut next_post = 0usize;
                        let mut completed = 0usize;
                        while !stop_bulk.load(Ordering::Acquire) || completed < min_bulk_iters {
                            while (!stop_bulk.load(Ordering::Acquire) || next_post < min_bulk_iters)
                                && (next_post - completed) < bulk_depth
                            {
                                let wr = 105_000 + next_post as u64;
                                r.qp.post_rdma_write(
                                    wr,
                                    &r.mr,
                                    0..mixed_bulk_size,
                                    r.remote_rkey,
                                    0,
                                )?;
                                bulk_started.store(true, Ordering::Release);
                                next_post += 1;
                            }
                            if completed == next_post {
                                break;
                            }
                            let wc = r.cq.poll_blocking(Duration::from_secs(30))?;
                            ensure!(
                                wc.status == WcStatus::Success && wc.opcode == WcOpcode::RdmaWrite,
                                "mixed bulk RDMA_WRITE failed: {wc:?}"
                            );
                            completed += 1;
                        }
                        Ok((completed, bt0.elapsed().as_secs_f64()))
                    })();
                    bulk_started.store(true, Ordering::Release);
                    let (samples, lat_mr) = lat_handle
                        .join()
                        .map_err(|_| anyhow::anyhow!("mixed latency thread panicked"))??;
                    lat_qp.post_send(109_999, &lat_mr, 0..16, 0x99)?;
                    poll_exact(&lat_cq, 109_999)?;
                    Ok((bulk_res?, samples))
                })?;
                ((bulk_done, bulk_secs), samples, rdma_delta(r, start)?)
            };

            let (crc32, _) = self.recv_done()?;
            ensure!(crc32 == expected_bulk_crc, "mixed bulk CRC mismatch");
            let (_, lat_p50_us, _, lat_p99_us, _) = summarize_latency(&mut samples);
            let lat_max_us = samples.iter().copied().fold(0.0f64, f64::max);
            let bulk_total_bytes = (bulk_done as u64) * (mixed_bulk_size as u64);
            self.report.mixed.push(MixedResult {
                transport: "usb4-rdma".into(),
                bulk_size_bytes: mixed_bulk_size,
                bulk_iters: bulk_done,
                bulk_total_bytes,
                bulk_gbytes_per_sec: (bulk_total_bytes as f64) / bulk_secs.max(1e-9) / 1e9,
                lat_size_bytes: lat_size,
                lat_iters,
                lat_p50_us,
                lat_p99_us,
                lat_max_us,
                rdma_tx_bytes_delta: delta.0,
                rdma_rx_bytes_delta: delta.1,
            });
        }
        Ok(())
    }

    pub(super) fn run_idle_wake_suite(&mut self) -> Result<()> {
        let idle_ms = self.opts.idle_ms;
        let idle_dur = Duration::from_millis(idle_ms);
        let warmup = self.opts.warmup;
        let idle_iters = self.opts.lat_iters.clamp(1, 50);
        for &size in self.opts.lat_sizes {
            let expected_crc = {
                let r = self.rdma()?;
                ensure!(
                    size <= r.mr.len().min(r.remote_mr_len),
                    "idle-wake size {size} exceeds MR"
                );
                write_pattern_mr(&r.mr, 0, size, 0x4E)?
            };
            self.req_ready(&ControlReq::RdmaIdleWake {
                size,
                idle_ms,
                iters: warmup + idle_iters,
            })?;
            let (mut samples, delta) = {
                let r = self.rdma()?;
                let start = rdma_counters(r)?;
                let mut samples = Vec::with_capacity(idle_iters);
                for i in 0..(warmup + idle_iters) {
                    std::thread::sleep(idle_dur);
                    let wr = 115_000 + (i as u64) * 2;
                    r.qp.post_recv(wr, &r.mr, 0..size, 2)?;
                    let t0 = Instant::now();
                    r.qp.post_send(wr + 1, &r.mr, 0..size, 1)?;
                    poll_send_recv(&r.cq, wr + 1, wr, true, "idle-wake")?;
                    if i >= warmup {
                        samples.push(t0.elapsed().as_secs_f64() * 1e6 / 2.0);
                    }
                }
                (samples, rdma_delta(r, start)?)
            };
            let (crc32, _) = self.recv_done()?;
            ensure!(crc32 == expected_crc, "idle-wake payload CRC mismatch");
            let (min_us, p50_us, _, p99_us, mean_us) = summarize_latency(&mut samples);
            self.report.idle_wake.push(IdleWakeResult {
                transport: "usb4-rdma".into(),
                size_bytes: size,
                idle_ms,
                iters: idle_iters,
                min_us,
                p50_us,
                p99_us,
                mean_us,
                rdma_tx_bytes_delta: delta.0,
                rdma_rx_bytes_delta: delta.1,
            });
        }
        Ok(())
    }

    pub(super) fn run_verify_suite(&mut self) -> Result<()> {
        let (cap, peer_rkey) = {
            let r = self.rdma()?;
            (r.mr.len().min(r.remote_mr_len) / 2, r.mr.rkey())
        };
        ensure!(cap >= 128, "MR too small for verify suite (need >= 256 B)");
        let sizes: Vec<usize> = VERIFY_BOUNDARY_SIZES
            .iter()
            .copied()
            .filter(|&s| s <= cap)
            .collect();
        ensure!(!sizes.is_empty(), "MR too small for verify boundaries");

        self.req_ready(&ControlReq::RdmaVerify {
            max_size: cap,
            peer_rkey,
        })?;

        // Phase 1: boundary Send/Recv echo and CRC verification.
        for (idx, &sz) in sizes.iter().enumerate() {
            let r = self.rdma()?;
            let start = rdma_counters(r)?;
            let expected_crc = write_pattern_mr(&r.mr, 0, sz, 0xA0u8.wrapping_add(idx as u8))?;
            let base = 125_000 + (idx as u64) * 2;
            r.qp.post_recv(base + 1, &r.mr, cap..(cap + sz), 0x200 + idx as u64)?;
            r.qp.post_send(base, &r.mr, 0..sz, 0x100 + idx as u64)?;
            let wc = poll_send_recv(&r.cq, base, base + 1, false, "verify Phase 1")?;
            ensure!(
                wc.byte_len == sz as u64 && wc.tag_or_imm == 0x200 + idx as u64,
                "verify echo metadata mismatch for size={sz}: {wc:?}"
            );
            let got_crc = read_crc_mr(&r.mr, cap, sz)?;
            ensure!(
                got_crc == expected_crc,
                "verify boundary CRC mismatch at size={sz}: got={got_crc:#x} expected={expected_crc:#x}"
            );
            let delta = rdma_delta(r, start)?;
            self.report.verify.push(VerifyResult {
                check: format!("send_recv_{sz}"),
                size_bytes: sz,
                passed: true,
                crc32: got_crc,
                detail: "send/recv echo tag + crc32 match".into(),
                rdma_tx_bytes_delta: delta.0,
                rdma_rx_bytes_delta: delta.1,
            });
        }

        // Wait for server's Phase 3 pre-posted receive barrier before Phase 2.
        {
            let r = self.rdma()?;
            r.qp.post_recv(125_999, &r.dummy_mr, 0..16, 0x300)?;
            let wc_barrier = poll_exact(&r.cq, 125_999)?;
            ensure!(
                wc_barrier.opcode == WcOpcode::Recv && wc_barrier.tag_or_imm == 0x300,
                "unexpected Phase 3 barrier wc: {wc_barrier:?}"
            );
        }

        // Phase 2: unaligned local/remote offset RDMA_WRITE -> RDMA_READ roundtrip.
        let unaligned_sz = sizes
            .iter()
            .copied()
            .filter(|&s| s + 64 <= cap)
            .max()
            .unwrap_or(1);
        let remote_unaligned_off = cap + 37;
        let unaligned_crc = {
            let r = self.rdma()?;
            let start = rdma_counters(r)?;
            let unaligned_crc = write_pattern_mr(&r.mr, 13, unaligned_sz, 0x5A)?;
            r.qp.post_rdma_write(
                126_000,
                &r.mr,
                13..(13 + unaligned_sz),
                r.remote_rkey,
                remote_unaligned_off as u64,
            )?;
            poll_exact(&r.cq, 126_000)?;
            r.qp.post_rdma_read(
                126_001,
                &r.mr,
                (cap + 19)..(cap + 19 + unaligned_sz),
                r.remote_rkey,
                remote_unaligned_off as u64,
            )?;
            poll_exact(&r.cq, 126_001)?;
            let readback_crc = read_crc_mr(&r.mr, cap + 19, unaligned_sz)?;
            ensure!(
                readback_crc == unaligned_crc,
                "verify unaligned write/read CRC mismatch"
            );
            let delta = rdma_delta(r, start)?;
            self.report.verify.push(VerifyResult {
                check: "write_read_unaligned".into(),
                size_bytes: unaligned_sz,
                passed: true,
                crc32: readback_crc,
                detail: format!(
                    "src_off=13 remote_off={remote_unaligned_off} dst_off={} crc32 match",
                    cap + 19
                ),
                rdma_tx_bytes_delta: delta.0,
                rdma_rx_bytes_delta: delta.1,
            });
            unaligned_crc
        };

        // Phase 3: send 3 ordered RDMA_WRITE_WITH_IMM ops and verify echo.
        let imm_sz = 4096usize.min(cap);
        let (start, imm_crc) = {
            let r = self.rdma()?;
            r.qp.post_recv(126_200, &r.dummy_mr, 0..16, 0)?;
            let start = rdma_counters(r)?;
            let mut imm_crc = 0u32;
            let mut wc_imm = None;
            for (idx, &imm) in VERIFY_IMM_SEQ.iter().enumerate() {
                imm_crc = write_pattern_mr(&r.mr, 0, imm_sz, 0xE0u8.wrapping_add(idx as u8))?;
                let send_wr_id = 126_100 + idx as u64;
                r.qp.post_rdma_write_imm(send_wr_id, &r.mr, 0..imm_sz, r.remote_rkey, 0, imm)?;
                if idx + 1 == VERIFY_IMM_SEQ.len() {
                    // On a shared send/recv CQ, the server's immediate echo (126_200)
                    // can arrive before the final write ACK (126_102).
                    let mut got_send = false;
                    for _ in 0..2 {
                        let wc = r.cq.poll_blocking(Duration::from_secs(30))?;
                        ensure!(
                            wc.status == WcStatus::Success,
                            "RDMA work completion failed: wr_id={} status={:?} opcode={:?}",
                            wc.wr_id,
                            wc.status,
                            wc.opcode
                        );
                        if wc.wr_id == send_wr_id && !got_send {
                            got_send = true;
                        } else if wc.wr_id == 126_200 && wc_imm.is_none() {
                            wc_imm = Some(wc);
                        } else {
                            anyhow::bail!(
                                "unexpected wr_id: got {} expected {} or 126200",
                                wc.wr_id,
                                send_wr_id
                            );
                        }
                    }
                } else {
                    poll_exact(&r.cq, send_wr_id)?;
                }
            }
            let wc_imm = wc_imm.context("missing Phase 3 echo completion 126200")?;
            ensure!(
                wc_imm.opcode == WcOpcode::RecvRdmaWithImm
                    && wc_imm.has_imm
                    && wc_imm.tag_or_imm == (VERIFY_IMM_SEQ[2] ^ 0xFFFF),
                "verify Phase 3 imm ordering mismatch: {wc_imm:?}"
            );
            (start, imm_crc)
        };
        let (crc32, _) = self.recv_done()?;
        ensure!(
            crc32 == imm_crc,
            "verify Phase 3 server payload CRC mismatch"
        );
        let delta = {
            let r = self.rdma()?;
            ensure!(
                read_crc_mr(&r.mr, 0, imm_sz)? == imm_crc,
                "verify Phase 3 initiator echo CRC mismatch"
            );
            rdma_delta(r, start)?
        };
        self.report.verify.push(VerifyResult {
            check: "write_imm_order".into(),
            size_bytes: imm_sz,
            passed: true,
            crc32: imm_crc,
            detail: "3x ordered immediate data + peer imm echo match".into(),
            rdma_tx_bytes_delta: delta.0,
            rdma_rx_bytes_delta: delta.1,
        });

        // Cross-check remote Phase 2 bytes over control channel.
        let (crc32, _) = self.req_done(&ControlReq::RdmaVerifyCrc {
            offset: remote_unaligned_off,
            size: unaligned_sz,
        })?;
        ensure!(
            crc32 == unaligned_crc,
            "remote unaligned CRC mismatch after Phase 2"
        );
        Ok(())
    }
}

pub(super) fn run_client(opts: ClientOpts<'_>) -> Result<()> {
    let want_rdma = !matches!(opts.only, TransportSelect::Tcp) && opts.rdma_socket.is_some();
    let want_tcp = !matches!(opts.only, TransportSelect::Rdma);

    if matches!(
        opts.suite,
        Suite::SendBw | Suite::Mixed | Suite::IdleWake | Suite::Verify
    ) && matches!(opts.only, TransportSelect::Tcp)
    {
        anyhow::bail!("selected suite requires --only rdma or both with an RDMA socket");
    }

    if (matches!(opts.only, TransportSelect::Rdma)
        || matches!(
            opts.suite,
            Suite::SendBw | Suite::Mixed | Suite::IdleWake | Suite::Verify
        ))
        && opts.rdma_socket.is_none()
    {
        anyhow::bail!("--socket (or USB4_RDMA_SOCKET) is required for this suite/--only rdma");
    }

    let ctrl =
        TcpStream::connect(opts.peer).with_context(|| format!("connect control {}", opts.peer))?;
    setup_tcp_stream(&ctrl)?;
    let peer_ip = ctrl.peer_addr()?.ip();
    let mut writer = ctrl.try_clone()?;
    let mut reader = BufReader::new(ctrl);

    let mut local_ctx_mr = if want_rdma {
        let (ctx, pd, cq, mr, dummy_mr) =
            alloc_rdma_base(opts.rdma_socket.unwrap(), opts.mr_bytes)?;
        Some((ctx, cq, pd, mr, dummy_mr))
    } else {
        None
    };

    let client_rkey = local_ctx_mr.as_ref().map(|(_, _, _, mr, _)| mr.rkey());
    send_json(
        &mut writer,
        &ControlReq::Hello {
            want_rdma,
            client_handle: None,
            client_rkey,
            client_mr_len: client_rkey.map(|_| opts.mr_bytes),
        },
    )?;

    let (rdma_avail, server_handle, server_rkey, server_mr_len, data_port) =
        match recv_json(&mut reader)? {
            ControlResp::HelloAck {
                rdma_available,
                server_handle,
                server_rkey,
                server_mr_len,
                data_port,
            } => (
                rdma_available,
                server_handle,
                server_rkey,
                server_mr_len,
                data_port,
            ),
            other => anyhow::bail!("expected HelloAck, got {other:?}"),
        };

    let rdma = if want_rdma {
        ensure!(rdma_avail, "server does not have RDMA enabled");
        let (ctx, cq, pd, mr, dummy_mr) = local_ctx_mr.take().unwrap();
        let handle = EndpointHandle::from_bytes(
            &server_handle.context("missing server handle in HelloAck")?,
        )?;
        let qp = pd.connect(&handle, &cq, &cq)?;
        Some(RdmaPeer {
            ctx,
            pd,
            cq,
            qp,
            mr,
            dummy_mr,
            remote_rkey: server_rkey.context("missing server rkey in HelloAck")?,
            remote_mr_len: server_mr_len.unwrap_or(opts.mr_bytes),
            listener: None,
            server_handle: Some(handle),
        })
    } else {
        None
    };

    let mut session = ClientSession {
        writer,
        reader,
        data_addr: SocketAddr::new(peer_ip, data_port),
        rdma,
        want_tcp,
        report: BenchReport {
            peer: opts.peer.to_string(),
            rdma_socket: opts.rdma_socket.map(|p| p.display().to_string()),
            latency: Vec::new(),
            bandwidth: Vec::new(),
            allreduce: Vec::new(),
            mixed: Vec::new(),
            idle_wake: Vec::new(),
            verify: Vec::new(),
        },
        opts: &opts,
    };

    match opts.suite {
        Suite::All => {
            session.run_latency_suite()?;
            session.run_bandwidth_suite()?;
            session.run_allreduce_suite()?;
        }
        Suite::Latency => session.run_latency_suite()?,
        Suite::Bandwidth => session.run_bandwidth_suite()?,
        Suite::Allreduce => session.run_allreduce_suite()?,
        Suite::SendBw => session.run_send_bw_suite()?,
        Suite::Mixed => session.run_mixed_suite()?,
        Suite::IdleWake => session.run_idle_wake_suite()?,
        Suite::Verify => session.run_verify_suite()?,
    }

    let _ = session.req_done(&ControlReq::Quit)?;

    print_report(&session.report);
    if let Some(path) = opts.json_out {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(path, serde_json::to_string_pretty(&session.report)?)?;
        eprintln!("wrote JSON report to {}", path.display());
    }
    Ok(())
}

pub(crate) fn run(command: Command) -> Result<()> {
    match command {
        Command::Raw {
            endpoint,
            bytes,
            receive,
            busy_poll,
            timeout_secs,
        } => crate::raw::run(
            &endpoint,
            bytes,
            receive,
            busy_poll,
            Duration::from_secs(timeout_secs),
        ),
        Command::Server {
            bind,
            socket,
            mr_bytes,
            once,
        } => {
            let rdma_socket = crate::resolve_optional_socket(socket);
            run_server(&bind, rdma_socket.as_ref(), mr_bytes, once)
        }
        Command::Client {
            peer,
            socket,
            suite,
            only,
            lat_sizes,
            bw_sizes,
            allreduce_elems,
            lat_iters,
            warmup,
            bw_total_bytes,
            mr_bytes,
            inflight,
            mixed_bulk_size,
            mixed_lat_sizes,
            idle_ms,
            json,
        } => {
            ensure!(lat_iters > 0, "latency iteration count must be positive");
            ensure!(
                (1..=32).contains(&inflight),
                "--inflight must be between 1 and 32"
            );
            ensure!(
                warmup.checked_add(lat_iters).is_some(),
                "iteration count overflow"
            );
            let peer = normalize_peer(&peer);
            let rdma_socket = match only {
                TransportSelect::Rdma => Some(crate::resolve_socket(socket)),
                TransportSelect::Both | TransportSelect::Tcp => {
                    crate::resolve_optional_socket(socket)
                }
            };
            let lat_sizes = parse_sizes(&lat_sizes)?;
            let bw_sizes = parse_sizes(&bw_sizes)?;
            let allreduce_elems = parse_positive_counts(&allreduce_elems)?;
            let mixed_lat_sizes = parse_sizes(&mixed_lat_sizes)?;
            run_client(ClientOpts {
                peer: &peer,
                rdma_socket: rdma_socket.as_ref(),
                suite,
                only,
                lat_sizes: &lat_sizes,
                bw_sizes: &bw_sizes,
                allreduce_elems: &allreduce_elems,
                lat_iters,
                warmup,
                bw_total_bytes,
                mr_bytes,
                inflight,
                mixed_bulk_size,
                mixed_lat_sizes: &mixed_lat_sizes,
                idle_ms,
                json_out: json.as_ref(),
            })
        }
    }
}
