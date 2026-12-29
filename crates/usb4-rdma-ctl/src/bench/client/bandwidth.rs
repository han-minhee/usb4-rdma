use anyhow::{Result, ensure};
use proto::{ControlReq, ControlResp, recv_json, send_json};
use stats::{BandwidthResult, DuplexTiming};
use std::{
    io::{Read, Write},
    time::Instant,
};
use usb4_rdma_core::WcStatus;

use super::super::helpers::*;
use super::super::*;
use super::ClientSession;

impl ClientSession<'_> {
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
}
