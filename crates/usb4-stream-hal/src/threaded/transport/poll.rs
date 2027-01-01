use crate::{Event, FastPoll};
use std::sync::atomic::Ordering;
use usb4_proto::{Error, Result, protocol::FrameHeader};

use super::super::*;

impl ThreadedLink {
    pub(super) fn poll_fast_inner(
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

    pub(super) fn poll_fast_batch_inner(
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
                drop(guard);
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
                drop(guard);
                Ok(count)
            }
        }
    }
}
