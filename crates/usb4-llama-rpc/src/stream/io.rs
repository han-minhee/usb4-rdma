use usb4_rdma_core::Result;

use super::{
    BATCH_WR_BASE, CREDIT_RETURN_THRESHOLD, CREDIT_WR, MAX_INFLIGHT_OPS, PREPOST_RECVS, RING_SLOTS,
    SLOT_SIZE, Stream, TIMEOUT, compute_batch_slots, encode_imm,
};

impl Stream {
    fn send_credit_return(&mut self) -> Result<()> {
        let credits = self.take_credits();
        if credits == 0 {
            return Ok(());
        }
        while self.tx_inflight_ops >= MAX_INFLIGHT_OPS {
            self.wait_one_tx()?;
        }
        let imm = encode_imm(0, 0, credits);
        self.tx_inflight_ops += 1;
        self.qp
            .post_rdma_write_imm(CREDIT_WR, &self.tx_mr, 0..0, self.peer_rkey, 0, imm)
    }

    fn ensure_peer_credits(&mut self, needed: usize) -> Result<()> {
        while self.peer_credits < needed {
            self.drain_nonblocking()?;
            if self.peer_credits >= needed {
                break;
            }
            if self.credits_to_return > 0 {
                self.send_credit_return()?;
            }
            let wc = self.rx.poll_blocking(TIMEOUT)?;
            self.handle_rx_completion(wc)?;
        }
        Ok(())
    }

    fn send_staged(&mut self) -> Result<()> {
        if self.staged == 0 {
            return Ok(());
        }
        self.ensure_peer_credits(1)?;
        let slot = self.tx_head;
        self.wait_tx_slot_free(slot)?;
        let off = slot * SLOT_SIZE;
        let len = self.staged;
        let imm = encode_imm(len as u32, 1, self.take_credits());
        self.tx_slot_busy[slot] = true;
        self.tx_inflight_ops += 1;
        self.peer_credits -= 1;
        self.tx_head = (slot + 1) % RING_SLOTS;
        self.staged = 0;
        self.qp.post_rdma_write_imm(
            slot as u64,
            &self.tx_mr,
            off..off + len,
            self.peer_rkey,
            off as u64,
            imm,
        )
    }

    pub(crate) fn submit(&mut self) -> Result<()> {
        self.send_staged()?;
        self.complete_all_sends()
    }

    pub(crate) fn stage(&mut self, mut data: &[u8]) -> Result<()> {
        while !data.is_empty() {
            if self.staged > 0 || data.len() < SLOT_SIZE {
                if self.staged == 0 {
                    self.wait_tx_slot_free(self.tx_head)?;
                }
                let take = data.len().min(SLOT_SIZE - self.staged);
                self.tx_mr
                    .write_bytes(self.tx_head * SLOT_SIZE + self.staged, &data[..take])?;
                self.staged += take;
                data = &data[take..];
                if self.staged == SLOT_SIZE {
                    self.send_staged()?;
                }
                continue;
            }

            self.ensure_peer_credits(1)?;
            let batch =
                compute_batch_slots(data.len(), self.tx_head, self.peer_credits, self.bulk_batch);
            let base_slot = self.tx_head;
            let base_off = base_slot * SLOT_SIZE;
            let batch_bytes = batch * SLOT_SIZE;
            while self.tx_inflight_ops >= MAX_INFLIGHT_OPS
                || (0..batch).any(|k| self.tx_slot_busy[base_slot + k])
            {
                self.drain_tx_nonblocking()?;
                if self.tx_inflight_ops < MAX_INFLIGHT_OPS
                    && (0..batch).all(|k| !self.tx_slot_busy[base_slot + k])
                {
                    break;
                }
                self.wait_one_tx()?;
            }
            self.tx_mr.write_bytes(base_off, &data[..batch_bytes])?;
            for k in 0..batch {
                self.tx_slot_busy[base_slot + k] = true;
            }
            let wr_id = self.next_batch_wr;
            self.next_batch_wr = wr_id.wrapping_add(1).max(BATCH_WR_BASE);
            self.tx_op_slots.push_back((wr_id, base_slot, batch));
            self.tx_inflight_ops += 1;
            self.peer_credits -= batch;
            self.tx_head = (base_slot + batch) % RING_SLOTS;
            let imm = encode_imm(batch_bytes as u32, batch as u16, self.take_credits());
            if let Err(err) = self.qp.post_rdma_write_imm(
                wr_id,
                &self.tx_mr,
                base_off..base_off + batch_bytes,
                self.peer_rkey,
                base_off as u64,
                imm,
            ) {
                self.tx_op_slots.pop_back();
                self.tx_inflight_ops -= 1;
                for k in 0..batch {
                    self.tx_slot_busy[base_slot + k] = false;
                }
                self.peer_credits += batch;
                self.tx_head = base_slot;
                return Err(err);
            }
            data = &data[batch_bytes..];
            self.drain_nonblocking()?;
        }
        Ok(())
    }

    pub(crate) fn receive(&mut self, mut data: &mut [u8], mut allow_idle: bool) -> Result<()> {
        // Flush pending request bytes without waiting on TX ACK so request TX
        // overlaps with peer compute and reply.
        if self.staged > 0 {
            self.send_staged()?;
        }
        while !data.is_empty() {
            while self.rx_ready.is_empty() {
                self.drain_rx_nonblocking()?;
                if !self.rx_ready.is_empty() {
                    break;
                }
                if self.credits_to_return > 0 {
                    self.send_credit_return()?;
                }
                let wc = if allow_idle {
                    self.rx.poll_blocking_idle(self.idle_spin, None)?
                } else {
                    self.rx.poll_blocking(TIMEOUT)?
                };
                self.handle_rx_completion(wc)?;
            }
            allow_idle = false;
            let span = *self.rx_ready.front().unwrap();
            let take = data.len().min(span.len - self.rx_cursor);
            let read_off = span.start_slot * SLOT_SIZE + self.rx_cursor;
            self.rx_mr.read_bytes(read_off, &mut data[..take])?;
            self.rx_cursor += take;
            data = &mut data[take..];
            if self.rx_cursor == span.len {
                self.rx_ready.pop_front();
                self.rx_unread_slots = self.rx_unread_slots.saturating_sub(span.slots_used);
                self.rx_cursor = 0;
                self.credits_to_return += span.slots_used as u16;
                if self.credits_to_return >= CREDIT_RETURN_THRESHOLD {
                    self.send_credit_return()?;
                }
            }
        }
        if self.posted_recvs < PREPOST_RECVS {
            self.replenish_recvs(PREPOST_RECVS)?;
        }
        if self.tx_inflight_ops > 0 {
            self.drain_tx_nonblocking()?;
        }
        Ok(())
    }
}
