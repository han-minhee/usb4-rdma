use super::super::rings::{RING_CAP, RX_SLAB_COUNT, RxKind, URING_RX_SLAB_BYTES};
use super::UringWorker;
use std::sync::atomic::Ordering;
use usb4_proto::{Result, protocol::MAX_FRAME};

impl UringWorker {
    pub(super) fn extract_complete(
        &mut self,
        pushed_rx: &mut bool,
        progressed: &mut bool,
    ) -> Result<()> {
        let cur_slab = self.cur_slab;
        // SAFETY: worker already received [0..framer.end()] and never overwrites bytes of
        // published frames until `slab_live[cur_slab]` returns to 0.
        let slab_view = unsafe {
            std::slice::from_raw_parts(
                self.rings.rx_slabs[cur_slab][0].get() as *const u8,
                URING_RX_SLAB_BYTES,
            )
        };
        let base_ptr = slab_view.as_ptr() as usize;
        let mut cached_rx_h = self.rings.rx_head.val.load(Ordering::Acquire);
        let mut added = 0usize;
        loop {
            if self.rx_t.wrapping_sub(cached_rx_h) >= RING_CAP {
                cached_rx_h = self.rings.rx_head.val.load(Ordering::Acquire);
                if self.rx_t.wrapping_sub(cached_rx_h) >= RING_CAP {
                    break;
                }
            }
            let frame = match self.framer.frame(slab_view) {
                Ok(Some(f)) => f,
                Ok(None) => break,
                Err(e) => {
                    if added > 0 {
                        self.rings.slab_live[cur_slab]
                            .val
                            .fetch_add(added, Ordering::Relaxed);
                    }
                    return Err(e);
                }
            };
            let (header, payload) = frame;
            let idx = self.rx_t & (RING_CAP - 1);
            let len = payload.len();
            let off = if len == 0 {
                0
            } else {
                payload.as_ptr() as usize - base_ptr
            };
            // SAFETY: worker exclusively writes free `rx_slots[idx]` before publishing `rx_tail`.
            let slot = unsafe { &mut *self.rings.rx_slots[idx].get() };
            slot.kind = RxKind::Frame;
            slot.slab = cur_slab;
            slot.start = off;
            slot.len = len;
            slot.header = header;
            added += 1;
            self.framer.consume();
            self.rx_t = self.rx_t.wrapping_add(1);
            *pushed_rx = true;
            *progressed = true;
        }
        if added > 0 {
            self.rings.slab_live[cur_slab]
                .val
                .fetch_add(added, Ordering::Relaxed);
        }
        Ok(())
    }

    pub(super) fn schedule_rx(&mut self) -> Result<bool> {
        if self.eof || self.active[0] || self.active[2] {
            return Ok(false);
        }
        let mut cur_slab = self.cur_slab;
        if URING_RX_SLAB_BYTES - self.framer.end() < MAX_FRAME {
            if self.framer.is_empty()
                && self.rings.slab_live[cur_slab].val.load(Ordering::Acquire) == 0
            {
                // SAFETY: tail is empty and zero live frames reference `cur_slab`.
                let cur = unsafe {
                    std::slice::from_raw_parts_mut(
                        self.rings.rx_slabs[cur_slab][0].get(),
                        URING_RX_SLAB_BYTES,
                    )
                };
                self.framer.compact(cur);
            } else {
                let next = (cur_slab + 1) % RX_SLAB_COUNT;
                if self.rings.slab_live[next].val.load(Ordering::Acquire) == 0 {
                    // SAFETY: worker owns the incomplete tail of `cur_slab` and all of `next`
                    // because `slab_live[next] == 0`.
                    unsafe {
                        let cur = std::slice::from_raw_parts(
                            self.rings.rx_slabs[cur_slab][0].get() as *const u8,
                            URING_RX_SLAB_BYTES,
                        );
                        let dst = std::slice::from_raw_parts_mut(
                            self.rings.rx_slabs[next][0].get(),
                            URING_RX_SLAB_BYTES,
                        );
                        self.framer.move_tail_to(cur, dst)?;
                    }
                    cur_slab = next;
                    self.cur_slab = next;
                } else {
                    return Ok(false);
                }
            }
        }
        let end = self.framer.end();
        if end >= URING_RX_SLAB_BYTES {
            return Ok(false);
        }
        let len = (URING_RX_SLAB_BYTES - end) as u32;
        if self.wait[0] {
            self.poll_failed[0] = false;
            let poll_entry = self.build_poll_sqe(libc::POLLIN, 3);
            let read_entry = self.build_read_sqe(cur_slab, end, len);
            self.push_sqe(poll_entry, 2)?;
            self.push_sqe(read_entry, 0)?;
        } else {
            let read_entry = self.build_read_sqe(cur_slab, end, len);
            self.push_sqe(read_entry, 0)?;
        }
        Ok(true)
    }
}
