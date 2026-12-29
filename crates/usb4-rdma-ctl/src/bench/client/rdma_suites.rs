use anyhow::{Result, ensure};
use proto::ControlReq;
use stats::{BandwidthResult, IdleWakeResult, MixedResult, summarize_latency};
use std::{
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, Instant},
};
use usb4_rdma_core::{AccessFlags, OwnedMr, WcOpcode, WcStatus};

use super::super::helpers::*;
use super::super::*;
use super::ClientSession;

impl ClientSession<'_> {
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
}
