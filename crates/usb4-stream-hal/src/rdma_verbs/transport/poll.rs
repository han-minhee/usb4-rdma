use crate::{Event, FastPoll};
use usb4_proto::{
    Error, Result,
    protocol::{FrameHeader, MAX_FRAME},
};

use super::super::*;
use super::RdmaVerbsLink;

impl RdmaVerbsLink {
    pub(super) fn drain_tx_completions_inner(&mut self) -> u64 {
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

    pub(super) fn poll_fast_inner(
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

    pub(super) fn poll_fast_batch_inner(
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
}
