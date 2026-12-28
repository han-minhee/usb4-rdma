//! Native RDMA Verbs (`libibverbs` / macOS `/usr/lib/librdma.dylib`) transport.
//!
//! Loads the system RDMA verbs library dynamically at runtime via `libloading`
//! so builds succeed cleanly without C header/linker dependencies on either
//! macOS (Apple Silicon Thunderbolt RDMA, macOS 26.2+) or Linux (`libibverbs.so.1`).
//!
//! Uses a fixed 2-MR ring design (`64` TX slots + `128` RX slots of `65_664` bytes)
//! to guarantee zero per-packet heap allocation while staying well below Apple's
//! early-driver memory-region ceiling.

use crate::{Event, FastPoll, LinkCapabilities, StreamTransport};
use std::{
    ffi::{c_int, c_void},
    os::fd::RawFd,
};
use usb4_proto::{
    Error, Result,
    protocol::{FrameHeader, MAX_FRAME, Packet, PacketPool},
};

use super::*;

/// Active RDMA Verbs reliable-connected transport implementing [`StreamTransport`].
pub struct RdmaVerbsLink {
    pub(super) handles: VerbsHandles,
    pub(super) caps: LinkCapabilities,
    pub(super) pool: PacketPool,
    pub(super) tx_base: u64,
    pub(super) tx_lkey: u32,
    pub(super) rx_base: u64,
    pub(super) _rx_lkey: u32,
    pub(super) _rx_sges: Box<[IbvSge; RX_SLOTS]>,
    pub(super) rx_wrs: Box<[IbvRecvWr; RX_SLOTS]>,
    pub(super) tx_free_mask: u64,
    pub(super) tx_in_flight: [(u64, usize); TX_SLOTS],
    pub(super) next_id: u64,
    pub(super) pending_rx: [(usize, usize); 32],
    pub(super) pending_rx_head: usize,
    pub(super) pending_rx_len: usize,
    pub(super) closed: bool,
    pub(super) comp_fd: Option<RawFd>,
    pub(super) poll_send_first: bool,
    pub(super) max_inline_data: u32,
}

// SAFETY: `RdmaVerbsLink` exclusively owns all `ibv_*` handles and the heap-pinned
// `_rx_sges`/`rx_wrs` arrays whose pointers only reference addresses inside `self`.
unsafe impl Send for RdmaVerbsLink {}

impl RdmaVerbsLink {
    pub(super) fn alloc_tx_slot(&mut self) -> Option<usize> {
        if self.tx_free_mask == 0 {
            return None;
        }
        let slot = self.tx_free_mask.trailing_zeros() as usize;
        self.tx_free_mask &= !(1u64 << slot);
        Some(slot)
    }

    pub(super) fn post_send_slot(&mut self, slot: usize, wire_len: usize) -> Result<u64> {
        let id = self.next_id;
        let Some(next_id) = id.checked_add(1) else {
            self.tx_free_mask |= 1u64 << slot;
            return Err(Error::Exhausted);
        };
        let post_send = {
            // SAFETY: `self.handles.qp` is valid and in `RTS`.
            unsafe { (*(*self.handles.qp).context).ops.post_send }
        };
        let Some(f) = post_send else {
            self.tx_free_mask |= 1u64 << slot;
            return Err(Error::Protocol("missing post_send op"));
        };
        self.next_id = next_id;
        self.tx_in_flight[slot] = (id, wire_len);

        let mut sge = IbvSge {
            addr: self.tx_base + (slot * SLOT_BYTES) as u64,
            length: wire_len as u32,
            lkey: self.tx_lkey,
        };
        let send_flags = if wire_len <= self.max_inline_data as usize {
            IBV_SEND_SIGNALED | (1 << 3) // IBV_SEND_INLINE
        } else {
            IBV_SEND_SIGNALED
        };
        let mut wr = IbvSendWr {
            wr_id: slot as u64,
            next: std::ptr::null_mut(),
            sg_list: &mut sge,
            num_sge: 1,
            opcode: IBV_WR_SEND,
            send_flags,
            imm_data: 0,
            wr: IbvSendWrUnion {
                rdma: IbvSendWrRdma {
                    remote_addr: 0,
                    rkey: 0,
                },
            },
            qp_type_xrc_remote_srqn: 0,
            ext: IbvSendWrExt {
                tso: IbvTso {
                    hdr: std::ptr::null_mut(),
                    hdr_sz: 0,
                    mss: 0,
                },
            },
        };
        let mut bad: *mut IbvSendWr = std::ptr::null_mut();
        // SAFETY: `self.handles.qp` is in `RTS`, and `wr`/`sge` stay alive for the synchronous `post_send` call;
        // the underlying slot memory stays pinned until `send_cq` completes `wr_id == slot`.
        let rc = unsafe { f(self.handles.qp, &mut wr, &mut bad) };
        if rc != 0 {
            self.tx_free_mask |= 1u64 << slot;
            return Err(std::io::Error::from_raw_os_error(rc).into());
        }
        Ok(id)
    }

    pub(super) fn poll_cq_batch(cq: *mut IbvCq, out: &mut [IbvWc]) -> Result<usize> {
        // SAFETY: `cq` is a valid CQ pointer and `out` is writable storage for `out.len()` completions.
        let n = unsafe {
            let f = (*(*cq).context)
                .ops
                .poll_cq
                .ok_or(Error::Protocol("missing poll_cq op"))?;
            f(cq, out.len() as c_int, out.as_mut_ptr())
        };
        if n < 0 {
            return Err(std::io::Error::from_raw_os_error(-n).into());
        }
        Ok(n as usize)
    }

    pub(super) fn poll_cq_one(cq: *mut IbvCq) -> Result<Option<IbvWc>> {
        let mut wc = IbvWc::default();
        let n = Self::poll_cq_batch(cq, std::slice::from_mut(&mut wc))?;
        Ok((n > 0).then_some(wc))
    }

    pub(super) fn repost_recv_batch(&mut self, slots: &[usize]) -> Result<()> {
        if slots.is_empty() {
            return Ok(());
        }
        for i in 0..slots.len() {
            let slot = slots[i];
            self.rx_wrs[slot].sg_list = &mut self._rx_sges[slot];
            self.rx_wrs[slot].next = if i + 1 < slots.len() {
                &mut self.rx_wrs[slots[i + 1]]
            } else {
                std::ptr::null_mut()
            };
        }
        let mut bad: *mut IbvRecvWr = std::ptr::null_mut();
        // SAFETY: `self.handles.qp` is in `RTS` and `rx_wrs`/`_rx_sges` live inside `Box`.
        let rc = unsafe {
            let f = (*(*self.handles.qp).context)
                .ops
                .post_recv
                .ok_or(Error::Protocol("missing post_recv op"))?;
            f(self.handles.qp, &mut self.rx_wrs[slots[0]], &mut bad)
        };
        for &slot in slots {
            self.rx_wrs[slot].next = std::ptr::null_mut();
        }
        if rc != 0 {
            return Err(std::io::Error::from_raw_os_error(rc).into());
        }
        Ok(())
    }

    pub(super) fn repost_recv(&mut self, slot: usize) -> Result<()> {
        self.repost_recv_batch(&[slot])
    }

    pub(super) fn push_pending_rx(&mut self, slot: usize, byte_len: usize) {
        let cap = self.pending_rx.len();
        debug_assert!(self.pending_rx_len < cap);
        let idx = (self.pending_rx_head + self.pending_rx_len) % cap;
        self.pending_rx[idx] = (slot, byte_len);
        self.pending_rx_len += 1;
    }

    pub(super) fn peek_pending_rx(&self) -> Option<(usize, usize)> {
        (self.pending_rx_len > 0).then_some(self.pending_rx[self.pending_rx_head])
    }

    pub(super) fn pop_pending_rx(&mut self) {
        if self.pending_rx_len > 0 {
            self.pending_rx_head = (self.pending_rx_head + 1) % self.pending_rx.len();
            self.pending_rx_len -= 1;
        }
    }

    pub(super) fn deliver_rx(
        &mut self,
        slot: usize,
        byte_len: usize,
        on_rx: &mut dyn FnMut(FrameHeader, &[u8]) -> Result<bool>,
    ) -> Result<FastPoll> {
        let ptr = (self.rx_base as *const u8).wrapping_add(slot * SLOT_BYTES);
        // SAFETY: HCA has completed writing `byte_len` bytes into `rx_region[slot]` before issuing this WC.
        let frame = unsafe { std::slice::from_raw_parts(ptr, byte_len) };
        let (header, payload) = match Packet::decode_raw(frame) {
            Ok(decoded) => decoded,
            Err(e) => {
                self.closed = true;
                return Err(e);
            }
        };
        if on_rx(header, payload)? {
            return Ok(FastPoll::Delivered);
        }
        let packet = self.pool.packet(header, payload)?;
        Ok(FastPoll::Event(Event::Received(packet)))
    }
}

impl StreamTransport for RdmaVerbsLink {
    fn capabilities(&self) -> LinkCapabilities {
        self.caps
    }

    fn raw_fd(&self) -> Option<RawFd> {
        self.comp_fd
    }

    fn drain_wake_fd(&self) {
        if self.comp_fd.is_none() || self.handles.channel.is_null() {
            return;
        }
        let (Some(get_ev), Some(ack_ev)) = (
            self.handles.api.get_cq_event,
            self.handles.api.ack_cq_events,
        ) else {
            return;
        };
        let mut cq: *mut IbvCq = std::ptr::null_mut();
        let mut cq_ctx: *mut c_void = std::ptr::null_mut();
        let mut acked = 0u32;
        // SAFETY: `channel` is non-blocking and valid; loop drains pending notification tokens.
        while unsafe { get_ev(self.handles.channel, &mut cq, &mut cq_ctx) } == 0 {
            acked = acked.saturating_add(1);
        }
        if acked > 0 {
            // SAFETY: acknowledging the exact count of dequeued events on `recv_cq`.
            unsafe {
                ack_ev(self.handles.recv_cq, acked);
                if let Some(notify) = (*(*self.handles.recv_cq).context).ops.req_notify_cq {
                    let _ = notify(self.handles.recv_cq, 0);
                }
            }
        }
    }

    fn can_submit_direct(&self) -> bool {
        !self.closed && self.tx_free_mask != 0
    }

    fn can_submit_data(&self) -> bool {
        !self.closed && self.tx_free_mask.count_ones() > 8
    }

    fn try_submit(&mut self, packet: &Packet) -> Result<Option<u64>> {
        if self.closed {
            return Err(Error::Disconnected);
        }
        if packet.header.kind.is_data_plane() && !self.can_submit_data() {
            return Ok(None);
        }
        let Some(slot) = self.alloc_tx_slot() else {
            return Ok(None);
        };
        let ptr = (self.tx_base as *mut u8).wrapping_add(slot * SLOT_BYTES);
        // SAFETY: `slot` is exclusively owned by this TX submission until send completion frees it.
        let dst = unsafe { std::slice::from_raw_parts_mut(ptr, SLOT_BYTES) };
        let wire_len = match packet.encode(dst) {
            Ok(n) => n,
            Err(e) => {
                self.tx_free_mask |= 1u64 << slot;
                return Err(e);
            }
        };
        self.post_send_slot(slot, wire_len).map(Some)
    }

    fn try_submit_with(
        &mut self,
        header: &FrameHeader,
        fill: &mut dyn FnMut(&mut [u8]) -> Result<()>,
    ) -> Result<Option<u64>> {
        if self.closed {
            return Err(Error::Disconnected);
        }
        if header.kind.is_data_plane() && !self.can_submit_data() {
            return Ok(None);
        }
        let Some(slot) = self.alloc_tx_slot() else {
            return Ok(None);
        };
        let ptr = (self.tx_base as *mut u8).wrapping_add(slot * SLOT_BYTES);
        // SAFETY: `slot` is exclusively owned by this TX submission until send completion frees it.
        let dst = unsafe { std::slice::from_raw_parts_mut(ptr, SLOT_BYTES) };
        let wire_len = match Packet::encode_with(header, dst, fill) {
            Ok(n) => n,
            Err(e) => {
                self.tx_free_mask |= 1u64 << slot;
                return Err(e);
            }
        };
        self.post_send_slot(slot, wire_len).map(Some)
    }

    fn poll(&mut self) -> Result<Option<Event>> {
        match self.poll_fast(&mut |_, _| Ok(false))? {
            FastPoll::Event(e) => Ok(Some(e)),
            FastPoll::Delivered | FastPoll::None => Ok(None),
        }
    }

    fn has_pending_tx(&self) -> bool {
        self.tx_free_mask != u64::MAX
    }

    fn drain_tx_completions(&mut self) -> u64 {
        if self.closed || self.tx_free_mask == u64::MAX {
            return 0;
        }
        let mut total = 0u64;
        let mut wcs = [IbvWc::default(); 32];
        loop {
            let Ok(n) = Self::poll_cq_batch(self.handles.send_cq, &mut wcs) else {
                self.closed = true;
                break;
            };
            if n == 0 {
                break;
            }
            for wc in &wcs[..n] {
                if wc.status != IBV_WC_SUCCESS {
                    self.closed = true;
                    return total;
                }
                let slot = wc.wr_id as usize;
                if slot >= TX_SLOTS {
                    self.closed = true;
                    return total;
                }
                let (_, wire_len) = self.tx_in_flight[slot];
                self.tx_free_mask |= 1u64 << slot;
                total += wire_len as u64;
            }
            if n < wcs.len() {
                break;
            }
        }
        total
    }

    fn poll_fast(
        &mut self,
        on_rx: &mut dyn FnMut(FrameHeader, &[u8]) -> Result<bool>,
    ) -> Result<FastPoll> {
        if self.closed {
            return Ok(FastPoll::None);
        }
        if let Some((slot, byte_len)) = self.peek_pending_rx() {
            let res = self.deliver_rx(slot, byte_len, on_rx)?;
            self.pop_pending_rx();
            self.repost_recv(slot)?;
            return Ok(res);
        }
        let check_send_first = self.tx_free_mask == 0 || self.poll_send_first;
        self.poll_send_first = !self.poll_send_first;

        if check_send_first && let Some(wc) = Self::poll_cq_one(self.handles.send_cq)? {
            if wc.status != IBV_WC_SUCCESS {
                self.closed = true;
                return Err(Error::Disconnected);
            }
            let slot = wc.wr_id as usize;
            if slot >= TX_SLOTS {
                self.closed = true;
                return Err(Error::Protocol("RDMA send completion slot out of bounds"));
            }
            let (id, wire_len) = self.tx_in_flight[slot];
            self.tx_free_mask |= 1u64 << slot;
            return Ok(FastPoll::Event(Event::Sent(id, wire_len)));
        }

        if let Some(wc) = Self::poll_cq_one(self.handles.recv_cq)? {
            if wc.status != IBV_WC_SUCCESS {
                self.closed = true;
                return Err(Error::Disconnected);
            }
            let slot = wc.wr_id as usize;
            let byte_len = wc.byte_len as usize;
            if slot >= RX_SLOTS || byte_len > MAX_FRAME {
                self.closed = true;
                return Err(Error::Protocol("RDMA receive completion out of bounds"));
            }
            self.push_pending_rx(slot, byte_len);
            let res = self.deliver_rx(slot, byte_len, on_rx)?;
            self.pop_pending_rx();
            self.repost_recv(slot)?;
            return Ok(res);
        }

        if !check_send_first && let Some(wc) = Self::poll_cq_one(self.handles.send_cq)? {
            if wc.status != IBV_WC_SUCCESS {
                self.closed = true;
                return Err(Error::Disconnected);
            }
            let slot = wc.wr_id as usize;
            if slot >= TX_SLOTS {
                self.closed = true;
                return Err(Error::Protocol("RDMA send completion slot out of bounds"));
            }
            let (id, wire_len) = self.tx_in_flight[slot];
            self.tx_free_mask |= 1u64 << slot;
            return Ok(FastPoll::Event(Event::Sent(id, wire_len)));
        }
        Ok(FastPoll::None)
    }

    fn poll_fast_batch(
        &mut self,
        max: usize,
        on_rx: &mut dyn FnMut(FrameHeader, &[u8]) -> Result<bool>,
        on_event: &mut dyn FnMut(Event) -> Result<()>,
    ) -> Result<usize> {
        if self.closed || max == 0 {
            return Ok(0);
        }
        let mut count = 0usize;
        let mut repost_slots = [0usize; 32];
        let mut repost_len = 0usize;

        while count < max
            && let Some((slot, byte_len)) = self.peek_pending_rx()
        {
            match self.deliver_rx(slot, byte_len, on_rx) {
                Ok(res) => {
                    self.pop_pending_rx();
                    repost_slots[repost_len] = slot;
                    repost_len += 1;
                    count += 1;
                    if let FastPoll::Event(ev) = res
                        && let Err(e) = on_event(ev)
                    {
                        let _ = self.repost_recv_batch(&repost_slots[..repost_len]);
                        return Err(e);
                    }
                }
                Err(e) => {
                    let _ = self.repost_recv_batch(&repost_slots[..repost_len]);
                    return Err(e);
                }
            }
        }
        let mut wcs = [IbvWc::default(); 32];
        let send_limit = (max - count).min(wcs.len());
        if send_limit > 0 {
            let n_send = match Self::poll_cq_batch(self.handles.send_cq, &mut wcs[..send_limit]) {
                Ok(n) => n,
                Err(e) => {
                    let _ = self.repost_recv_batch(&repost_slots[..repost_len]);
                    return Err(e);
                }
            };
            for wc in &wcs[..n_send] {
                if wc.status != IBV_WC_SUCCESS {
                    let _ = self.repost_recv_batch(&repost_slots[..repost_len]);
                    self.closed = true;
                    return Err(Error::Disconnected);
                }
                let slot = wc.wr_id as usize;
                if slot >= TX_SLOTS {
                    let _ = self.repost_recv_batch(&repost_slots[..repost_len]);
                    self.closed = true;
                    return Err(Error::Protocol("RDMA send completion slot out of bounds"));
                }
                let (id, wire_len) = self.tx_in_flight[slot];
                self.tx_free_mask |= 1u64 << slot;
                if let Err(e) = on_event(Event::Sent(id, wire_len)) {
                    let _ = self.repost_recv_batch(&repost_slots[..repost_len]);
                    return Err(e);
                }
                count += 1;
            }
        }
        let rx_limit = (max - count)
            .min(self.pending_rx.len() - self.pending_rx_len)
            .min(wcs.len());
        if rx_limit > 0 {
            let n_rx = match Self::poll_cq_batch(self.handles.recv_cq, &mut wcs[..rx_limit]) {
                Ok(n) => n,
                Err(e) => {
                    let _ = self.repost_recv_batch(&repost_slots[..repost_len]);
                    return Err(e);
                }
            };
            for wc in &wcs[..n_rx] {
                if wc.status != IBV_WC_SUCCESS {
                    let _ = self.repost_recv_batch(&repost_slots[..repost_len]);
                    self.closed = true;
                    return Err(Error::Disconnected);
                }
                let slot = wc.wr_id as usize;
                let byte_len = wc.byte_len as usize;
                if slot >= RX_SLOTS || byte_len > MAX_FRAME {
                    let _ = self.repost_recv_batch(&repost_slots[..repost_len]);
                    self.closed = true;
                    return Err(Error::Protocol("RDMA receive completion out of bounds"));
                }
                self.push_pending_rx(slot, byte_len);
            }
            while count < max
                && repost_len < repost_slots.len()
                && let Some((slot, byte_len)) = self.peek_pending_rx()
            {
                match self.deliver_rx(slot, byte_len, on_rx) {
                    Ok(res) => {
                        self.pop_pending_rx();
                        repost_slots[repost_len] = slot;
                        repost_len += 1;
                        count += 1;
                        if let FastPoll::Event(ev) = res
                            && let Err(e) = on_event(ev)
                        {
                            let _ = self.repost_recv_batch(&repost_slots[..repost_len]);
                            return Err(e);
                        }
                    }
                    Err(e) => {
                        let _ = self.repost_recv_batch(&repost_slots[..repost_len]);
                        return Err(e);
                    }
                }
            }
        }
        self.repost_recv_batch(&repost_slots[..repost_len])?;
        Ok(count)
    }

    fn shutdown(&mut self) -> Result<()> {
        self.closed = true;
        Ok(())
    }
}
