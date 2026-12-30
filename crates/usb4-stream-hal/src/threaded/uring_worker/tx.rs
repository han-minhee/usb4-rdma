use super::super::rings::{BULK_WRITEV_FRAMES, CTRL_RING_CAP, TX_RING_CAP, TX_WRITEV_IOVS};
use super::{TX_FIXED_BYTES, TxFlight, UringWorker};
use std::sync::atomic::Ordering;
use usb4_proto::{
    Result,
    protocol::{HEADER, Packet},
};

impl UringWorker {
    pub(super) fn schedule_tx(&mut self) -> Result<bool> {
        if self.tx_closed || self.active[1] || self.active[3] {
            return Ok(false);
        }
        let ctrl_tx_h = self.rings.ctrl_tx_head.val.load(Ordering::Relaxed);
        let ctrl_tx_t = self.rings.ctrl_tx_tail.val.load(Ordering::Acquire);
        let tx_h = self.rings.tx_head.val.load(Ordering::Relaxed);
        let tx_t = self.rings.tx_tail.val.load(Ordering::Acquire);

        let bulk_mid_frame = tx_h != tx_t && {
            let idx = tx_h & (TX_RING_CAP - 1);
            // SAFETY: worker exclusively updates `slot.written` until advancing `tx_head`.
            unsafe { (*self.rings.tx_slots[idx].get()).written > 0 }
        };

        if !bulk_mid_frame && ctrl_tx_h != ctrl_tx_t {
            let ctrl_mid_frame = {
                let idx = ctrl_tx_h & (CTRL_RING_CAP - 1);
                // SAFETY: worker exclusively owns `ctrl_tx_slots[idx]`.
                unsafe { (*self.rings.ctrl_tx_slots[idx].get()).written > 0 }
            };
            let max_frames = if ctrl_mid_frame { 1 } else { TX_WRITEV_IOVS };
            let count = ctrl_tx_t.wrapping_sub(ctrl_tx_h).min(max_frames);
            let batch_end = ctrl_tx_h.wrapping_add(count);
            while {
                let rem = batch_end.wrapping_sub(self.ctrl_encoded_t);
                rem > 0 && rem <= CTRL_RING_CAP
            } {
                let idx = self.ctrl_encoded_t & (CTRL_RING_CAP - 1);
                // SAFETY: worker exclusively reads payload and writes header+CRC in this slot
                // between `ctrl_encoded_t` and `ctrl_tx_tail` published by Service.
                let slot = unsafe { &mut *self.rings.ctrl_tx_slots[idx].get() };
                let h = slot.header;
                let (start, wire_len) =
                    Packet::encode_header_and_crc_at(&mut slot.frame, HEADER, &h)?;
                slot.start = start;
                slot.wire_len = wire_len;
                slot.written = 0;
                self.ctrl_encoded_t = self.ctrl_encoded_t.wrapping_add(1);
            }
            let mut total_bytes = 0usize;
            for k in 0..count {
                let idx = ctrl_tx_h.wrapping_add(k) & (CTRL_RING_CAP - 1);
                // SAFETY: worker exclusively owns slots in `[ctrl_tx_h..ctrl_tx_t)`.
                let slot = unsafe { &*self.rings.ctrl_tx_slots[idx].get() };
                let rem = slot.wire_len - slot.written;
                total_bytes += rem;
                // SAFETY: `slot.frame` remains live and immutable until `ctrl_tx_head` advances.
                let ptr = unsafe { slot.frame.as_ptr().add(slot.start + slot.written) };
                self.tx_iovs[k] = libc::iovec {
                    iov_base: ptr.cast_mut().cast(),
                    iov_len: rem,
                };
            }
            let write_entry = if total_bytes <= TX_FIXED_BYTES {
                let mut off = 0usize;
                for k in 0..count {
                    let iov = self.tx_iovs[k];
                    // SAFETY: `iov` points to live immutable bytes in `ctrl_tx_slots` and
                    // `total_bytes <= TX_FIXED_BYTES` bounds the destination.
                    unsafe {
                        std::ptr::copy_nonoverlapping(
                            iov.iov_base.cast::<u8>(),
                            self.tx_fixed.as_mut_ptr().add(off),
                            iov.iov_len,
                        );
                    }
                    off += iov.iov_len;
                }
                self.build_write_fixed_sqe(total_bytes as u32)
            } else {
                self.build_write_sqe(count)
            };
            self.tx_flight = TxFlight::Ctrl {
                start_h: ctrl_tx_h,
                count,
            };
            if self.wait[1] {
                self.poll_failed[1] = false;
                let poll_entry = self.build_poll_sqe(libc::POLLOUT, 4);
                self.push_sqe(poll_entry, 3)?;
                self.push_sqe(write_entry, 1)?;
            } else {
                self.push_sqe(write_entry, 1)?;
            }
            return Ok(true);
        }

        if tx_h != tx_t {
            let max_frames = if bulk_mid_frame {
                1
            } else {
                BULK_WRITEV_FRAMES
            };
            let count = tx_t.wrapping_sub(tx_h).min(max_frames);
            let batch_end = tx_h.wrapping_add(count);
            while {
                let rem = batch_end.wrapping_sub(self.encoded_t);
                rem > 0 && rem <= TX_RING_CAP
            } {
                let idx = self.encoded_t & (TX_RING_CAP - 1);
                // SAFETY: worker exclusively reads payload and writes header+CRC in this slot
                // between `encoded_t` and `tx_tail` published by Service.
                let slot = unsafe { &mut *self.rings.tx_slots[idx].get() };
                let h = slot.header;
                if slot.ext.is_some() {
                    let (start, hdr_len) =
                        Packet::encode_header_only_at(&mut slot.frame, HEADER, &h)?;
                    slot.start = start;
                    slot.hdr_len = hdr_len;
                    slot.wire_len = hdr_len + slot.payload_len;
                } else {
                    let (start, wire_len) =
                        Packet::encode_header_and_crc_at(&mut slot.frame, HEADER, &h)?;
                    slot.start = start;
                    slot.hdr_len = wire_len;
                    slot.wire_len = wire_len;
                }
                slot.written = 0;
                self.encoded_t = self.encoded_t.wrapping_add(1);
            }
            let mut iov_n = 0usize;
            let mut has_ext = false;
            let mut total_bytes = 0usize;
            for k in 0..count {
                let idx = tx_h.wrapping_add(k) & (TX_RING_CAP - 1);
                // SAFETY: worker exclusively owns slots in `[tx_h..tx_t)`.
                let slot = unsafe { &*self.rings.tx_slots[idx].get() };
                if let Some(ext) = slot.ext.as_ref() {
                    has_ext = true;
                    if slot.written < slot.hdr_len {
                        // SAFETY: header slice lives in `slot.frame` until `tx_head` advances.
                        let ptr = unsafe { slot.frame.as_ptr().add(slot.start + slot.written) };
                        let len = slot.hdr_len - slot.written;
                        total_bytes += len;
                        self.tx_iovs[iov_n] = libc::iovec {
                            iov_base: ptr.cast_mut().cast(),
                            iov_len: len,
                        };
                        iov_n += 1;
                    }
                    let payload_off = slot.written.saturating_sub(slot.hdr_len);
                    let payload_rem = ext.len().saturating_sub(payload_off);
                    if payload_rem > 0 {
                        // SAFETY: `ext` keeps the MR mapping live and readable until dropped after CQE.
                        let ptr = unsafe { ext.as_ptr().add(payload_off) };
                        total_bytes += payload_rem;
                        self.tx_iovs[iov_n] = libc::iovec {
                            iov_base: ptr.cast_mut().cast(),
                            iov_len: payload_rem,
                        };
                        iov_n += 1;
                    }
                } else {
                    let rem = slot.wire_len - slot.written;
                    total_bytes += rem;
                    // SAFETY: `slot.frame` stays live and immutable until `tx_head` advances.
                    let ptr = unsafe { slot.frame.as_ptr().add(slot.start + slot.written) };
                    self.tx_iovs[iov_n] = libc::iovec {
                        iov_base: ptr.cast_mut().cast(),
                        iov_len: rem,
                    };
                    iov_n += 1;
                }
            }
            let write_entry = if !has_ext && total_bytes <= TX_FIXED_BYTES {
                let mut off = 0usize;
                for k in 0..iov_n {
                    let iov = self.tx_iovs[k];
                    // SAFETY: `iov` points to live immutable bytes in `tx_slots` and
                    // `total_bytes <= TX_FIXED_BYTES` bounds the destination.
                    unsafe {
                        std::ptr::copy_nonoverlapping(
                            iov.iov_base.cast::<u8>(),
                            self.tx_fixed.as_mut_ptr().add(off),
                            iov.iov_len,
                        );
                    }
                    off += iov.iov_len;
                }
                self.build_write_fixed_sqe(total_bytes as u32)
            } else {
                self.build_write_sqe(iov_n)
            };
            self.tx_flight = TxFlight::Bulk {
                start_h: tx_h,
                count,
            };
            if self.wait[1] {
                self.poll_failed[1] = false;
                let poll_entry = self.build_poll_sqe(libc::POLLOUT, 4);
                self.push_sqe(poll_entry, 3)?;
                self.push_sqe(write_entry, 1)?;
            } else {
                self.push_sqe(write_entry, 1)?;
            }
            return Ok(true);
        }
        Ok(false)
    }
}
