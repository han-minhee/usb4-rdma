use usb4_rdma_core::{Error, Result, WcOpcode, WcStatus, WorkCompletion};

use super::{
    BATCH_WR_BASE, CREDIT_WR, IMM_TAG, MAX_INFLIGHT_OPS, PREPOST_RECVS, RECV_WR, RING_SLOTS,
    RxSpan, SLOT_SIZE, Stream, TIMEOUT, decode_imm,
};

impl Stream {
    pub(super) fn take_credits(&mut self) -> u16 {
        let credits = self.credits_to_return;
        self.credits_to_return = 0;
        credits
    }

    pub(super) fn handle_tx_completion(&mut self, wc: WorkCompletion) -> Result<()> {
        if wc.status != WcStatus::Success {
            return Err(Error::Disconnected);
        }
        if wc.opcode != WcOpcode::RdmaWrite || wc.qp_id != self.qp.id() {
            return Err(Error::Protocol("unexpected RPC RDMA write completion"));
        }
        if self.tx_inflight_ops == 0 {
            return Err(Error::Protocol("unexpected extra RPC TX completion"));
        }
        self.tx_inflight_ops -= 1;
        if wc.wr_id == CREDIT_WR {
            if wc.byte_len != 0 {
                return Err(Error::Protocol("unexpected RPC credit write length"));
            }
            return Ok(());
        }
        if wc.wr_id >= BATCH_WR_BASE {
            let pos = self
                .tx_op_slots
                .iter()
                .position(|&(id, _, _)| id == wc.wr_id)
                .ok_or(Error::Protocol("unexpected RPC TX batch completion"))?;
            let (_, base_slot, count) = self.tx_op_slots.remove(pos).unwrap();
            for k in 0..count {
                let s = base_slot + k;
                if s >= RING_SLOTS || !self.tx_slot_busy[s] {
                    return Err(Error::Protocol("unexpected RPC TX batch slot state"));
                }
                self.tx_slot_busy[s] = false;
            }
            return Ok(());
        }
        let slot =
            usize::try_from(wc.wr_id).map_err(|_| Error::Protocol("invalid RPC TX wr_id"))?;
        if slot >= RING_SLOTS || !self.tx_slot_busy[slot] {
            return Err(Error::Protocol("unexpected RPC TX slot completion"));
        }
        self.tx_slot_busy[slot] = false;
        Ok(())
    }

    pub(super) fn replenish_recvs(&mut self, target: usize) -> Result<()> {
        while self.posted_recvs < target {
            self.qp
                .post_standing_recv(RECV_WR, &self.imm_mr, 0..0, IMM_TAG)?;
            self.posted_recvs += 1;
        }
        Ok(())
    }

    pub(super) fn handle_rx_completion(&mut self, wc: WorkCompletion) -> Result<()> {
        if wc.status != WcStatus::Success {
            return Err(Error::Disconnected);
        }
        if wc.wr_id != RECV_WR
            || wc.opcode != WcOpcode::RecvRdmaWithImm
            || wc.qp_id != self.qp.id()
            || !wc.has_imm
        {
            return Err(Error::Protocol("unexpected RPC immediate completion"));
        }
        self.posted_recvs = self.posted_recvs.saturating_sub(1);
        if self.posted_recvs <= PREPOST_RECVS / 2 {
            self.replenish_recvs(PREPOST_RECVS)?;
        }
        let (payload_bytes, slots_used, credits_returned) = decode_imm(wc.tag_or_imm);
        if credits_returned > 0 {
            self.peer_credits = self
                .peer_credits
                .checked_add(credits_returned as usize)
                .filter(|&c| c <= RING_SLOTS)
                .ok_or(Error::Protocol("peer credit overflow"))?;
        }
        if slots_used > 0 {
            if slots_used > RING_SLOTS
                || payload_bytes == 0
                || payload_bytes > slots_used * SLOT_SIZE
                || self.rx_expected_slot + slots_used > RING_SLOTS
            {
                return Err(Error::Protocol("invalid RPC immediate descriptor"));
            }
            if self
                .rx_unread_slots
                .saturating_add(self.credits_to_return as usize)
                .saturating_add(slots_used)
                > RING_SLOTS
            {
                return Err(Error::Protocol("RPC receive ring overflow"));
            }
            self.rx_ready.push_back(RxSpan {
                start_slot: self.rx_expected_slot,
                len: payload_bytes,
                slots_used,
            });
            self.rx_unread_slots += slots_used;
            self.rx_expected_slot = (self.rx_expected_slot + slots_used) % RING_SLOTS;
        } else if payload_bytes != 0 {
            return Err(Error::Protocol("nonzero payload with zero slots"));
        }
        Ok(())
    }

    pub(super) fn drain_tx_nonblocking(&mut self) -> Result<()> {
        let mut buf = [WorkCompletion {
            wr_id: 0,
            status: WcStatus::Success,
            opcode: WcOpcode::RdmaWrite,
            byte_len: 0,
            tag_or_imm: 0,
            has_imm: false,
            qp_id: 0,
        }; 16];
        loop {
            let n = self.tx.poll(&mut buf)?;
            if n == 0 {
                break;
            }
            for &wc in &buf[..n] {
                self.handle_tx_completion(wc)?;
            }
        }
        Ok(())
    }

    pub(super) fn drain_rx_nonblocking(&mut self) -> Result<()> {
        let mut buf = [WorkCompletion {
            wr_id: 0,
            status: WcStatus::Success,
            opcode: WcOpcode::RecvRdmaWithImm,
            byte_len: 0,
            tag_or_imm: 0,
            has_imm: false,
            qp_id: 0,
        }; 16];
        loop {
            let n = self.rx.poll(&mut buf)?;
            if n == 0 {
                break;
            }
            for &wc in &buf[..n] {
                self.handle_rx_completion(wc)?;
            }
        }
        Ok(())
    }

    pub(super) fn drain_nonblocking(&mut self) -> Result<()> {
        self.drain_tx_nonblocking()?;
        self.drain_rx_nonblocking()
    }

    pub(super) fn wait_one_tx(&mut self) -> Result<()> {
        let wc = self.tx.poll_blocking(TIMEOUT)?;
        self.handle_tx_completion(wc)
    }

    pub(super) fn wait_tx_slot_free(&mut self, slot: usize) -> Result<()> {
        if self.tx_slot_busy[slot] || self.tx_inflight_ops >= MAX_INFLIGHT_OPS {
            self.drain_tx_nonblocking()?;
        }
        while self.tx_slot_busy[slot] || self.tx_inflight_ops >= MAX_INFLIGHT_OPS {
            self.wait_one_tx()?;
        }
        Ok(())
    }

    pub(super) fn complete_all_sends(&mut self) -> Result<()> {
        if self.tx_inflight_ops > 0 {
            self.drain_tx_nonblocking()?;
        }
        while self.tx_inflight_ops > 0 {
            self.wait_one_tx()?;
        }
        Ok(())
    }
}
