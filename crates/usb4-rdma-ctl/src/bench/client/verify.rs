use anyhow::{Result, ensure};
use proto::ControlReq;
use stats::VerifyResult;
use std::time::Duration;
use usb4_rdma_core::{WcOpcode, WcStatus};

use super::super::helpers::*;
use super::super::*;
use super::ClientSession;

impl ClientSession<'_> {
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
