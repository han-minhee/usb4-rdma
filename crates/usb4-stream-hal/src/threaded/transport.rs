use crate::os::{drain_fd, wake_fd};
use crate::{Event, FastPoll, LinkCapabilities, StreamTransport};
use std::{
    os::fd::RawFd,
    sync::atomic::{Ordering, fence},
};
use usb4_proto::{
    Error, Result,
    protocol::{CHUNK, EAGER_INLINE_MAX, FLAG_HEADER_CRC, FrameHeader, HEADER, Packet},
};

use super::*;

impl StreamTransport for ThreadedLink {
    fn capabilities(&self) -> LinkCapabilities {
        self.caps
    }

    fn raw_fd(&self) -> Option<RawFd> {
        Some(match &self.mode {
            RingKind::Generic(r) => r.rx_wake.read_fd(),
            RingKind::Direct(r) => r.rx_wake.read_fd(),
        })
    }

    fn drain_completed_bytes(&mut self) -> u64 {
        match &self.mode {
            RingKind::Generic(_) => 0,
            RingKind::Direct(r) => r.tx_completed_bytes.swap(0, Ordering::AcqRel),
        }
    }

    fn set_consumer_sleeping(&self, sleeping: bool) {
        let ord = if sleeping {
            Ordering::SeqCst
        } else {
            Ordering::Release
        };
        match &self.mode {
            RingKind::Generic(r) => r.service_sleeping.store(sleeping, ord),
            RingKind::Direct(r) => r.service_sleeping.store(sleeping, ord),
        }
    }

    fn has_pending_rx(&self) -> bool {
        match &self.mode {
            RingKind::Generic(r) => {
                r.error.load(Ordering::SeqCst)
                    || r.rx_head.val.load(Ordering::Relaxed) != r.rx_tail.val.load(Ordering::SeqCst)
            }
            RingKind::Direct(r) => {
                r.error.load(Ordering::SeqCst)
                    || r.ctrl_rx_head.val.load(Ordering::Relaxed)
                        != r.ctrl_rx_tail.val.load(Ordering::SeqCst)
                    || r.rx_head.val.load(Ordering::Relaxed) != r.rx_tail.val.load(Ordering::SeqCst)
                    || r.tx_completed_bytes.load(Ordering::SeqCst) != 0
            }
        }
    }

    fn drain_wake_fd(&self) {
        let fd = match &self.mode {
            RingKind::Generic(r) => r.rx_wake.read_fd(),
            RingKind::Direct(r) => r.rx_wake.read_fd(),
        };
        drain_fd(fd);
    }

    fn can_submit_direct(&self) -> bool {
        match &self.mode {
            RingKind::Generic(_) => self.can_submit_with_limit(RING_CAP),
            RingKind::Direct(_) => self.can_submit_with_limit(TX_RING_CAP),
        }
    }

    fn can_submit_data(&self) -> bool {
        match &self.mode {
            RingKind::Generic(_) => self.can_submit_with_limit(RING_CAP - 8),
            RingKind::Direct(_) => self.can_submit_with_limit(BULK_MAX_QUEUED),
        }
    }

    fn can_submit_control(&self) -> bool {
        self.can_submit_ctrl()
    }

    fn try_submit(&mut self, p: &Packet) -> Result<Option<u64>> {
        if p.header.length as usize != p.data().len() {
            return Err(Error::Protocol("payload length changed"));
        }
        self.try_submit_with(&p.header, &mut |out| {
            out.copy_from_slice(p.data());
            Ok(())
        })
    }

    fn try_submit_with(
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

    fn try_submit_zero_copy(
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

    fn poll(&mut self) -> Result<Option<Event>> {
        match self.poll_fast(&mut |_, _| Ok(false))? {
            FastPoll::Event(e) => Ok(Some(e)),
            FastPoll::Delivered | FastPoll::None => Ok(None),
        }
    }

    fn poll_fast(
        &mut self,
        on_rx: &mut dyn FnMut(FrameHeader, &[u8]) -> Result<bool>,
    ) -> Result<FastPoll> {
        match &self.mode {
            RingKind::Generic(r) => {
                take_error(&r.error, &r.cause)?;
                let h = r.rx_head.val.load(Ordering::Relaxed);
                let t = r.rx_tail.val.load(Ordering::Acquire);
                if h == t {
                    return Ok(FastPoll::None);
                }
                let idx = h & (RING_CAP - 1);
                // SAFETY: Service exclusively reads rx_slots[rx_head] between rx_head and rx_tail.
                let slot = unsafe { &*r.rx_slots[idx].get() };
                let res = match slot.kind {
                    RxKind::Frame => {
                        if on_rx(slot.header, &slot.payload[..slot.len])? {
                            FastPoll::Delivered
                        } else {
                            FastPoll::Event(Event::Received(
                                self.pool.packet(slot.header, &slot.payload[..slot.len])?,
                            ))
                        }
                    }
                    RxKind::Sent => FastPoll::Event(Event::Sent(slot.id, slot.len)),
                    RxKind::Closed => FastPoll::Event(Event::Closed),
                };
                r.rx_head.val.store(h.wrapping_add(1), Ordering::Release);
                Ok(res)
            }
            RingKind::Direct(r) => {
                take_error(&r.error, &r.cause)?;
                if r.closed.load(Ordering::Acquire) {
                    return Err(Error::Disconnected);
                }
                let ctrl_h = r.ctrl_rx_head.val.load(Ordering::Relaxed);
                let ctrl_t = r.ctrl_rx_tail.val.load(Ordering::Acquire);
                let (is_ctrl, h, idx, head_ref, slots) = if ctrl_h != ctrl_t {
                    (
                        true,
                        ctrl_h,
                        ctrl_h & (CTRL_RING_CAP - 1),
                        &r.ctrl_rx_head,
                        &r.ctrl_rx_slots,
                    )
                } else {
                    let bulk_h = r.rx_head.val.load(Ordering::Relaxed);
                    let bulk_t = r.rx_tail.val.load(Ordering::Acquire);
                    if bulk_h == bulk_t {
                        return Ok(FastPoll::None);
                    }
                    (
                        false,
                        bulk_h,
                        bulk_h & (RING_CAP - 1),
                        &r.rx_head,
                        &r.rx_slots,
                    )
                };
                let _ = is_ctrl;
                // SAFETY: Service exclusively reads the chosen slot between head and tail.
                let slot = unsafe { &*slots[idx].get() };
                let res = match slot.kind {
                    RxKind::Frame => {
                        let slab = slot.slab;
                        let payload = if slot.len == 0 {
                            &[]
                        } else {
                            // SAFETY: Worker published [start..start+len] via tail Release and
                            // keeps slab_live[slab] > 0 until we decrement below.
                            unsafe {
                                std::slice::from_raw_parts(
                                    r.rx_slabs[slab][slot.start].get() as *const u8,
                                    slot.len,
                                )
                            }
                        };
                        let outcome = if on_rx(slot.header, payload)? {
                            FastPoll::Delivered
                        } else {
                            FastPoll::Event(Event::Received(
                                self.pool.packet(slot.header, payload)?,
                            ))
                        };
                        r.slab_live[slab].val.fetch_sub(1, Ordering::Release);
                        outcome
                    }
                    RxKind::Sent => unreachable!(),
                    RxKind::Closed => FastPoll::Event(Event::Closed),
                };
                head_ref.val.store(h.wrapping_add(1), Ordering::Release);
                Ok(res)
            }
        }
    }

    fn poll_fast_batch(
        &mut self,
        max: usize,
        on_rx: &mut dyn FnMut(FrameHeader, &[u8]) -> Result<bool>,
        on_event: &mut dyn FnMut(Event) -> Result<()>,
    ) -> Result<usize> {
        match &self.mode {
            RingKind::Generic(r) => {
                take_error(&r.error, &r.cause)?;
                let start_h = r.rx_head.val.load(Ordering::Relaxed);
                let t = r.rx_tail.val.load(Ordering::Acquire);
                if start_h == t {
                    return Ok(0);
                }
                struct GenericGuard<'a> {
                    r: &'a SharedRings,
                    h: usize,
                    start_h: usize,
                }
                impl Drop for GenericGuard<'_> {
                    fn drop(&mut self) {
                        if self.h != self.start_h {
                            self.r.rx_head.val.store(self.h, Ordering::Release);
                        }
                    }
                }
                let mut guard = GenericGuard {
                    r,
                    h: start_h,
                    start_h,
                };
                let mut count = 0usize;
                while count < max && guard.h != t {
                    let idx = guard.h & (RING_CAP - 1);
                    // SAFETY: Service exclusively reads rx_slots[rx_head] between rx_head and rx_tail.
                    let slot = unsafe { &*r.rx_slots[idx].get() };
                    match slot.kind {
                        RxKind::Frame => {
                            let payload = &slot.payload[..slot.len];
                            if on_rx(slot.header, payload)? {
                                guard.h = guard.h.wrapping_add(1);
                                count += 1;
                            } else {
                                let p = self.pool.packet(slot.header, payload)?;
                                guard.h = guard.h.wrapping_add(1);
                                count += 1;
                                on_event(Event::Received(p))?;
                            }
                        }
                        RxKind::Sent => {
                            let ev = Event::Sent(slot.id, slot.len);
                            guard.h = guard.h.wrapping_add(1);
                            count += 1;
                            on_event(ev)?;
                        }
                        RxKind::Closed => {
                            guard.h = guard.h.wrapping_add(1);
                            count += 1;
                            on_event(Event::Closed)?;
                            break;
                        }
                    }
                }
                Ok(count)
            }
            RingKind::Direct(r) => {
                take_error(&r.error, &r.cause)?;
                if r.closed.load(Ordering::Acquire) {
                    return Err(Error::Disconnected);
                }
                let start_ctrl_h = r.ctrl_rx_head.val.load(Ordering::Relaxed);
                let ctrl_t = r.ctrl_rx_tail.val.load(Ordering::Acquire);
                let start_h = r.rx_head.val.load(Ordering::Relaxed);
                let t = r.rx_tail.val.load(Ordering::Acquire);
                if start_ctrl_h == ctrl_t && start_h == t {
                    return Ok(0);
                }
                struct DirectGuard<'a> {
                    r: &'a DirectRings,
                    ctrl_h: usize,
                    start_ctrl_h: usize,
                    h: usize,
                    start_h: usize,
                    slab_dec: [usize; MAX_RX_SLABS],
                }
                impl Drop for DirectGuard<'_> {
                    fn drop(&mut self) {
                        for (slab, &dec) in self.slab_dec.iter().enumerate() {
                            if dec > 0 {
                                self.r.slab_live[slab].val.fetch_sub(dec, Ordering::Release);
                            }
                        }
                        if self.ctrl_h != self.start_ctrl_h {
                            self.r
                                .ctrl_rx_head
                                .val
                                .store(self.ctrl_h, Ordering::Release);
                        }
                        if self.h != self.start_h {
                            self.r.rx_head.val.store(self.h, Ordering::Release);
                        }
                    }
                }
                let mut guard = DirectGuard {
                    r,
                    ctrl_h: start_ctrl_h,
                    start_ctrl_h,
                    h: start_h,
                    start_h,
                    slab_dec: [0; MAX_RX_SLABS],
                };
                let mut count = 0usize;
                // Drain express control RX ring ahead of bulk RX slots so latency frames
                // never queue behind bulk transfers.
                while count < max && guard.ctrl_h != ctrl_t {
                    let idx = guard.ctrl_h & (CTRL_RING_CAP - 1);
                    // SAFETY: Service exclusively reads ctrl_rx_slots between ctrl_rx_head and ctrl_rx_tail.
                    let slot = unsafe { &*r.ctrl_rx_slots[idx].get() };
                    match slot.kind {
                        RxKind::Frame => {
                            let slab = slot.slab;
                            let payload = if slot.len == 0 {
                                &[]
                            } else {
                                // SAFETY: Worker published [start..start+len] via ctrl_rx_tail Release
                                // and keeps slab_live[slab] > 0 until DirectGuard::drop decrements.
                                unsafe {
                                    std::slice::from_raw_parts(
                                        r.rx_slabs[slab][slot.start].get() as *const u8,
                                        slot.len,
                                    )
                                }
                            };
                            if on_rx(slot.header, payload)? {
                                guard.slab_dec[slab] += 1;
                                guard.ctrl_h = guard.ctrl_h.wrapping_add(1);
                                count += 1;
                            } else {
                                let p = self.pool.packet(slot.header, payload)?;
                                guard.slab_dec[slab] += 1;
                                guard.ctrl_h = guard.ctrl_h.wrapping_add(1);
                                count += 1;
                                on_event(Event::Received(p))?;
                            }
                        }
                        RxKind::Sent => unreachable!(),
                        RxKind::Closed => {
                            guard.ctrl_h = guard.ctrl_h.wrapping_add(1);
                            count += 1;
                            on_event(Event::Closed)?;
                            return Ok(count);
                        }
                    }
                }
                while count < max && guard.h != t {
                    let idx = guard.h & (RING_CAP - 1);
                    // SAFETY: Service exclusively reads rx_slots[rx_head] between rx_head and rx_tail.
                    let slot = unsafe { &*r.rx_slots[idx].get() };
                    match slot.kind {
                        RxKind::Frame => {
                            let slab = slot.slab;
                            let payload = if slot.len == 0 {
                                &[]
                            } else {
                                // SAFETY: Worker published [start..start+len] via rx_tail Release and
                                // keeps slab_live[slab] > 0 until DirectGuard::drop decrements below.
                                unsafe {
                                    std::slice::from_raw_parts(
                                        r.rx_slabs[slab][slot.start].get() as *const u8,
                                        slot.len,
                                    )
                                }
                            };
                            if on_rx(slot.header, payload)? {
                                guard.slab_dec[slab] += 1;
                                guard.h = guard.h.wrapping_add(1);
                                count += 1;
                            } else {
                                let p = self.pool.packet(slot.header, payload)?;
                                guard.slab_dec[slab] += 1;
                                guard.h = guard.h.wrapping_add(1);
                                count += 1;
                                on_event(Event::Received(p))?;
                            }
                        }
                        RxKind::Sent => unreachable!(),
                        RxKind::Closed => {
                            guard.h = guard.h.wrapping_add(1);
                            count += 1;
                            on_event(Event::Closed)?;
                            break;
                        }
                    }
                }
                Ok(count)
            }
        }
    }

    fn flush(&mut self) -> Result<()> {
        match &self.mode {
            RingKind::Generic(r) => {
                if r.worker_sleeping.load(Ordering::Acquire)
                    && r.tx_head.val.load(Ordering::Acquire)
                        != r.tx_tail.val.load(Ordering::Acquire)
                {
                    wake_fd(r.tx_wake.write_fd());
                }
            }
            RingKind::Direct(r) => {
                if r.worker_sleeping.load(Ordering::Acquire)
                    && (r.ctrl_tx_head.val.load(Ordering::Acquire)
                        != r.ctrl_tx_tail.val.load(Ordering::Acquire)
                        || r.tx_head.val.load(Ordering::Acquire)
                            != r.tx_tail.val.load(Ordering::Acquire))
                {
                    wake_fd(r.tx_wake.write_fd());
                }
            }
        }
        Ok(())
    }

    fn shutdown(&mut self) -> Result<()> {
        match &self.mode {
            RingKind::Generic(r) => {
                r.stop.store(true, Ordering::Release);
                r.tx_wake.wake();
            }
            RingKind::Direct(r) => {
                r.stop.store(true, Ordering::Release);
                r.tx_wake.wake();
            }
        }
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
        Ok(())
    }
}
