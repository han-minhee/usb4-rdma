use std::{collections::VecDeque, time::Duration};
use usb4_rdma_core::{
    CompletionQueue, Error, OwnedMr, QueuePair, Result, WcOpcode, WcStatus, WorkCompletion,
};

pub(crate) const SLOT_SIZE: usize = usb4_rdma_core::ipc::WINDOW;
pub(crate) const RING_SLOTS: usize = 32;
pub(crate) const DEFAULT_BULK_BATCH: usize = 4;
pub(crate) const PREPOST_RECVS: usize = 8;
pub(crate) const CREDIT_RETURN_THRESHOLD: u16 = (RING_SLOTS / 4) as u16;
pub(crate) const MAX_INFLIGHT_OPS: usize = 24;
pub(crate) const TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_IDLE_SPIN_US: u64 = 200;

const HANDSHAKE_BYTES: usize = 16;
const HANDSHAKE_MAGIC: [u8; 4] = *b"U4R3";
const HANDSHAKE_TAG: u64 = 0;
const IMM_TAG: u64 = 1;

const HANDSHAKE_SEND_WR: u64 = 100;
const HANDSHAKE_RECV_WR: u64 = 101;
const RECV_WR: u64 = 200;
const CREDIT_WR: u64 = 201;
pub(crate) const BATCH_WR_BASE: u64 = 1000;

const _: () = assert!(RING_SLOTS <= 32);
const _: () = assert!(DEFAULT_BULK_BATCH <= RING_SLOTS);
const _: () = assert!((HANDSHAKE_SEND_WR as usize) >= RING_SLOTS);

#[derive(Clone, Copy)]
pub(crate) struct RxSpan {
    start_slot: usize,
    len: usize,
    slots_used: usize,
}

pub(crate) struct Stream {
    pub(super) qp: QueuePair,
    pub(super) tx: CompletionQueue,
    pub(super) rx: CompletionQueue,
    pub(super) tx_mr: OwnedMr,
    pub(super) rx_mr: OwnedMr,
    pub(super) imm_mr: OwnedMr,
    pub(super) peer_rkey: u64,
    pub(super) bulk_batch: usize,
    pub(super) idle_spin: Duration,
    pub(super) tx_head: usize,
    pub(super) tx_slot_busy: [bool; RING_SLOTS],
    pub(super) tx_op_slots: VecDeque<(u64, usize, usize)>,
    pub(super) next_batch_wr: u64,
    pub(crate) tx_inflight_ops: usize,
    pub(super) peer_credits: usize,
    pub(crate) staged: usize,
    pub(super) posted_recvs: usize,
    pub(super) rx_expected_slot: usize,
    pub(super) rx_ready: VecDeque<RxSpan>,
    pub(super) rx_unread_slots: usize,
    pub(super) rx_cursor: usize,
    pub(super) credits_to_return: u16,
    pub(crate) failed: bool,
}

#[inline]
pub(crate) fn encode_imm(payload_bytes: u32, slots_used: u16, credits_returned: u16) -> u64 {
    (payload_bytes as u64) | ((slots_used as u64) << 32) | ((credits_returned as u64) << 48)
}

#[inline]
pub(crate) fn decode_imm(imm: u64) -> (usize, usize, u16) {
    let payload_bytes = (imm & 0xffff_ffff) as usize;
    let slots_used = ((imm >> 32) & 0xffff) as usize;
    let credits_returned = ((imm >> 48) & 0xffff) as u16;
    (payload_bytes, slots_used, credits_returned)
}

#[inline]
pub(crate) fn compute_batch_slots(
    remaining_bytes: usize,
    tx_head: usize,
    peer_credits: usize,
    bulk_batch: usize,
) -> usize {
    let avail_slots = remaining_bytes / SLOT_SIZE;
    let max_contiguous = RING_SLOTS - tx_head;
    avail_slots
        .min(bulk_batch)
        .min(max_contiguous)
        .min(peer_credits)
}

pub(crate) fn idle_spin_from_env() -> Duration {
    let micros = std::env::var("USB4_RPC_IDLE_SPIN_US")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(DEFAULT_IDLE_SPIN_US);
    Duration::from_micros(micros)
}

impl Stream {
    fn take_credits(&mut self) -> u16 {
        let credits = self.credits_to_return;
        self.credits_to_return = 0;
        credits
    }

    fn handle_tx_completion(&mut self, wc: WorkCompletion) -> Result<()> {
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

    fn replenish_recvs(&mut self, target: usize) -> Result<()> {
        while self.posted_recvs < target {
            self.qp
                .post_standing_recv(RECV_WR, &self.imm_mr, 0..0, IMM_TAG)?;
            self.posted_recvs += 1;
        }
        Ok(())
    }

    fn handle_rx_completion(&mut self, wc: WorkCompletion) -> Result<()> {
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

    fn drain_tx_nonblocking(&mut self) -> Result<()> {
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

    fn drain_rx_nonblocking(&mut self) -> Result<()> {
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

    fn drain_nonblocking(&mut self) -> Result<()> {
        self.drain_tx_nonblocking()?;
        self.drain_rx_nonblocking()
    }

    fn wait_one_tx(&mut self) -> Result<()> {
        let wc = self.tx.poll_blocking(TIMEOUT)?;
        self.handle_tx_completion(wc)
    }

    fn wait_tx_slot_free(&mut self, slot: usize) -> Result<()> {
        if self.tx_slot_busy[slot] || self.tx_inflight_ops >= MAX_INFLIGHT_OPS {
            self.drain_tx_nonblocking()?;
        }
        while self.tx_slot_busy[slot] || self.tx_inflight_ops >= MAX_INFLIGHT_OPS {
            self.wait_one_tx()?;
        }
        Ok(())
    }

    fn complete_all_sends(&mut self) -> Result<()> {
        if self.tx_inflight_ops > 0 {
            self.drain_tx_nonblocking()?;
        }
        while self.tx_inflight_ops > 0 {
            self.wait_one_tx()?;
        }
        Ok(())
    }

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

pub(crate) fn exchange_ring_params(
    qp: &QueuePair,
    tx: &CompletionQueue,
    rx: &CompletionQueue,
    tx_mr: &OwnedMr,
    rx_mr: &OwnedMr,
    imm_mr: &OwnedMr,
) -> Result<u64> {
    let mut local_hs = [0u8; HANDSHAKE_BYTES];
    local_hs[0..4].copy_from_slice(&HANDSHAKE_MAGIC);
    local_hs[4..12].copy_from_slice(&rx_mr.rkey().to_le_bytes());
    local_hs[12..14].copy_from_slice(&(RING_SLOTS as u16).to_le_bytes());
    local_hs[14..16].copy_from_slice(&((SLOT_SIZE / 1024) as u16).to_le_bytes());

    tx_mr.write_bytes(0, &local_hs)?;
    qp.post_recv(HANDSHAKE_RECV_WR, rx_mr, 0..HANDSHAKE_BYTES, HANDSHAKE_TAG)?;
    qp.post_send(HANDSHAKE_SEND_WR, tx_mr, 0..HANDSHAKE_BYTES, HANDSHAKE_TAG)?;

    let tx_wc = tx.poll_blocking(TIMEOUT)?;
    if tx_wc.status != WcStatus::Success {
        return Err(Error::Disconnected);
    }
    if tx_wc.wr_id != HANDSHAKE_SEND_WR
        || tx_wc.opcode != WcOpcode::Send
        || tx_wc.qp_id != qp.id()
        || tx_wc.byte_len != HANDSHAKE_BYTES as u64
    {
        return Err(Error::Protocol("unexpected RPC handshake send completion"));
    }

    let rx_wc = rx.poll_blocking(TIMEOUT)?;
    if rx_wc.status != WcStatus::Success {
        return Err(Error::Disconnected);
    }
    if rx_wc.wr_id != HANDSHAKE_RECV_WR
        || rx_wc.opcode != WcOpcode::Recv
        || rx_wc.qp_id != qp.id()
        || rx_wc.tag_or_imm != HANDSHAKE_TAG
        || rx_wc.byte_len != HANDSHAKE_BYTES as u64
    {
        return Err(Error::Protocol("unexpected RPC handshake recv completion"));
    }

    let mut peer_hs = [0u8; HANDSHAKE_BYTES];
    rx_mr.read_bytes(0, &mut peer_hs)?;
    if peer_hs[0..4] != HANDSHAKE_MAGIC {
        return Err(Error::Protocol("RPC handshake magic mismatch"));
    }
    let peer_rkey = u64::from_le_bytes(peer_hs[4..12].try_into().unwrap());
    let peer_slots = u16::from_le_bytes(peer_hs[12..14].try_into().unwrap()) as usize;
    let peer_slot_kib = u16::from_le_bytes(peer_hs[14..16].try_into().unwrap()) as usize;
    if peer_rkey == 0 || peer_slots != RING_SLOTS || peer_slot_kib != SLOT_SIZE / 1024 {
        return Err(Error::Protocol("incompatible RPC ring parameters"));
    }

    for _ in 0..PREPOST_RECVS {
        qp.post_standing_recv(RECV_WR, imm_mr, 0..0, IMM_TAG)?;
    }
    Ok(peer_rkey)
}
