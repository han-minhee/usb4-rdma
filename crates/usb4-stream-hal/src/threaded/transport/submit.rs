use std::sync::atomic::{Ordering, fence};
use usb4_proto::{
    Error, Result,
    protocol::{CHUNK, EAGER_INLINE_MAX, FLAG_HEADER_CRC, FrameHeader, HEADER},
};

use super::super::*;

impl ThreadedLink {
    pub(super) fn try_submit_with_inner(
        &mut self,
        header: &FrameHeader,
        fill: &mut dyn FnMut(&mut [u8]) -> Result<()>,
    ) -> Result<Option<u64>> {
        header.validate()?;
        let len = header.length as usize;
        if len > CHUNK {
            return Err(Error::Protocol("payload exceeds chunk"));
        }
        let cap = if header.kind.is_data_plane() {
            RING_CAP - 8
        } else {
            RING_CAP
        };
        match &self.mode {
            RingKind::Generic(r) => {
                take_error(&r.error, &r.cause)?;
                let t = r.tx_tail.val.load(Ordering::Relaxed);
                if t.wrapping_sub(self.cached_tx_head.get()) >= cap {
                    let h = r.tx_head.val.load(Ordering::Acquire);
                    self.cached_tx_head.set(h);
                    if t.wrapping_sub(h) >= cap {
                        return Ok(None);
                    }
                }
                let id = self.next_tx_id;
                self.next_tx_id = id.checked_add(1).ok_or(Error::Exhausted)?;
                let idx = t & (RING_CAP - 1);
                // SAFETY: Service exclusively writes tx_slots[tx_tail] while ring is non-full.
                let slot = unsafe { &mut *r.tx_slots[idx].get() };
                slot.id = id;
                slot.header = *header;
                slot.len = len;
                fill(&mut slot.payload[..len])?;
                r.tx_tail.val.store(t.wrapping_add(1), Ordering::Release);
                fence(Ordering::SeqCst);
                if r.worker_sleeping.load(Ordering::Relaxed) {
                    r.tx_wake.wake();
                }
                Ok(Some(id))
            }
            RingKind::Direct(r) => {
                take_error(&r.error, &r.cause)?;
                if r.closed.load(Ordering::Acquire) {
                    return Err(Error::Disconnected);
                }
                if !header.kind.is_data_plane() && len <= EAGER_INLINE_MAX {
                    let t = r.ctrl_tx_tail.val.load(Ordering::Relaxed);
                    if t.wrapping_sub(self.cached_ctrl_tx_head.get()) >= CTRL_RING_CAP {
                        let h = r.ctrl_tx_head.val.load(Ordering::Acquire);
                        self.cached_ctrl_tx_head.set(h);
                        if t.wrapping_sub(h) >= CTRL_RING_CAP {
                            return Ok(None);
                        }
                    }
                    let id = self.next_tx_id;
                    self.next_tx_id = id.checked_add(1).ok_or(Error::Exhausted)?;
                    let idx = t & (CTRL_RING_CAP - 1);
                    // SAFETY: Service exclusively writes ctrl_tx_slots[ctrl_tx_tail] while ring is non-full.
                    let slot = unsafe { &mut *r.ctrl_tx_slots[idx].get() };
                    slot.header = *header;
                    slot.payload_len = len;
                    slot.written = 0;
                    fill(&mut slot.frame[HEADER..HEADER + len])?;
                    r.ctrl_tx_tail
                        .val
                        .store(t.wrapping_add(1), Ordering::Release);
                    fence(Ordering::SeqCst);
                    if r.worker_sleeping.load(Ordering::Relaxed) {
                        r.tx_wake.wake();
                    }
                    return Ok(Some(id));
                }
                let direct_cap = if header.kind.is_data_plane() {
                    BULK_MAX_QUEUED
                } else {
                    TX_RING_CAP
                };
                let t = r.tx_tail.val.load(Ordering::Relaxed);
                if t.wrapping_sub(self.cached_tx_head.get()) >= direct_cap {
                    let h = r.tx_head.val.load(Ordering::Acquire);
                    self.cached_tx_head.set(h);
                    if t.wrapping_sub(h) >= direct_cap {
                        return Ok(None);
                    }
                }
                let id = self.next_tx_id;
                self.next_tx_id = id.checked_add(1).ok_or(Error::Exhausted)?;
                let idx = t & (TX_RING_CAP - 1);
                // SAFETY: Service exclusively writes tx_slots[tx_tail] while ring is non-full.
                let slot = unsafe { &mut *r.tx_slots[idx].get() };
                slot.header = *header;
                slot.payload_len = len;
                slot.written = 0;
                slot.ext = None;
                fill(&mut slot.frame[HEADER..HEADER + len])?;
                r.tx_tail.val.store(t.wrapping_add(1), Ordering::Release);
                fence(Ordering::SeqCst);
                if r.worker_sleeping.load(Ordering::Relaxed) {
                    r.tx_wake.wake();
                }
                Ok(Some(id))
            }
        }
    }

    pub(super) fn try_submit_zero_copy_inner(
        &mut self,
        header: &FrameHeader,
        buf: crate::memory::TxBufferRef,
    ) -> Result<Option<u64>> {
        if !header.kind.is_data_plane() || (header.flags & FLAG_HEADER_CRC) == 0 {
            return Ok(None);
        }
        let RingKind::Direct(r) = &self.mode else {
            return Ok(None);
        };
        header.validate()?;
        let len = header.length as usize;
        if len != buf.len() || len > CHUNK {
            return Err(Error::Protocol("zero-copy payload length mismatch"));
        }
        take_error(&r.error, &r.cause)?;
        if r.closed.load(Ordering::Acquire) {
            return Err(Error::Disconnected);
        }
        let t = r.tx_tail.val.load(Ordering::Relaxed);
        if t.wrapping_sub(self.cached_tx_head.get()) >= BULK_MAX_QUEUED {
            let h = r.tx_head.val.load(Ordering::Acquire);
            self.cached_tx_head.set(h);
            if t.wrapping_sub(h) >= BULK_MAX_QUEUED {
                return Ok(None);
            }
        }
        let id = self.next_tx_id;
        self.next_tx_id = id.checked_add(1).ok_or(Error::Exhausted)?;
        let idx = t & (TX_RING_CAP - 1);
        // SAFETY: Service exclusively writes tx_slots[tx_tail] while ring is non-full.
        let slot = unsafe { &mut *r.tx_slots[idx].get() };
        slot.header = *header;
        slot.payload_len = len;
        slot.written = 0;
        slot.ext = Some(buf);
        r.tx_tail.val.store(t.wrapping_add(1), Ordering::Release);
        fence(Ordering::SeqCst);
        if r.worker_sleeping.load(Ordering::Relaxed) {
            r.tx_wake.wake();
        }
        Ok(Some(id))
    }
}
