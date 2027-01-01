use anyhow::{Result, ensure};
use proto::ControlReq;
use stats::{AllReduceResult, LatencyResult};
use std::{
    io::{Read, Write},
    time::Instant,
};

use super::super::*;
use super::ClientSession;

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
                    let mut samples = Vec::with_capacity(ar_iters);
                    for i in 0..(ar_warmup + ar_iters) {
                        let t0 = Instant::now();
                        // Post one single RDMA_WRITE_WITH_IMM per round; the daemon splits
                        // payloads >= 1 MiB into 64 KiB stripes across active healthy links
                        // internally, preserving a single WR and a single immediate completion.
                        let wr_base = 60_000 + (i as u64) * 1_000_000;
                        rdma_allreduce_round(
                            r,
                            i,
                            wr_base,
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
}
