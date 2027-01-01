use super::super::*;
use std::{cell::UnsafeCell, os::fd::RawFd, sync::atomic::Ordering};
use usb4_proto::{
    Error, Result,
    framer::Framer,
    protocol::{HEADER, MAX_FRAME, Packet},
};

#[cfg(target_os = "linux")]
#[inline]
unsafe fn send_tcp_iovs(fd: RawFd, iovs: &[libc::iovec]) -> isize {
    // SAFETY: caller supplies live `fd` and initialized `iovs` valid for the call duration.
    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = iovs.as_ptr().cast_mut();
    msg.msg_iovlen = iovs.len();
    // SAFETY: MSG_NOSIGNAL prevents SIGPIPE on peer reset; buffers live for duration of sendmsg.
    unsafe { libc::sendmsg(fd, &msg, libc::MSG_NOSIGNAL | libc::MSG_DONTWAIT) }
}

/// Observe a published ring tail and its monotonic batch doorbell with Acquire
/// ordering so every slot below `tail` is visible before the worker drains it.
#[inline]
pub(super) fn published_index(index: &AlignedIndex) -> (usize, u64) {
    let doorbell = index.doorbell_seq.load(Ordering::Acquire);
    let tail = index.val.load(Ordering::Acquire);
    (tail, doorbell)
}

/// Records completed TX bytes on the ordered slot-epoch tracker. If the bounded
/// tracker window is temporarily full, falls back to the atomic byte counter
/// so completed bytes are never lost and no heap allocation is needed.
#[inline]
pub(super) fn publish_tx_completion(
    completions: &SlotEpochTracker,
    r: &DirectRings,
    completed_bytes: u64,
) {
    if completed_bytes == 0 {
        return;
    }
    if completions
        .publish_next(CompletionRecord::new(0, completed_bytes, 0))
        .is_none()
    {
        r.tx_completed_bytes
            .fetch_add(completed_bytes, Ordering::Release);
    }
}

/// Write one contiguous buffer to `fd`, using `send(..., MSG_NOSIGNAL | MSG_DONTWAIT)` for
/// Linux TCP sockets and `write` elsewhere.
#[inline]
unsafe fn write_contiguous(fd: RawFd, is_tcp: bool, ptr: *const u8, len: usize) -> isize {
    #[cfg(target_os = "linux")]
    if is_tcp {
        // SAFETY: caller supplies a live `fd` and `ptr..ptr+len` readable for the call.
        // MSG_NOSIGNAL prevents SIGPIPE on peer reset.
        return unsafe { libc::send(fd, ptr.cast(), len, libc::MSG_NOSIGNAL | libc::MSG_DONTWAIT) };
    }
    #[cfg(not(target_os = "linux"))]
    let _ = is_tcp;
    // SAFETY: caller supplies a live `fd` and `ptr..ptr+len` readable for the call.
    unsafe { libc::write(fd, ptr.cast(), len) }
}

/// Write initialized `iovs` to `fd`, using `sendmsg(..., MSG_NOSIGNAL | MSG_DONTWAIT)` for
/// Linux TCP sockets and `write`/`writev` elsewhere.
#[inline]
unsafe fn write_iovs(fd: RawFd, is_tcp: bool, iovs: &[libc::iovec]) -> isize {
    if iovs.len() == 1 {
        #[cfg(target_os = "linux")]
        if is_tcp {
            // SAFETY: caller guarantees `fd` is live and `iovs` points to initialized buffers.
            return unsafe { send_tcp_iovs(fd, iovs) };
        }
        #[cfg(not(target_os = "linux"))]
        let _ = is_tcp;
        // SAFETY: caller guarantees `fd` is live and `iovs[0]` is valid for the call duration.
        unsafe { libc::write(fd, iovs[0].iov_base, iovs[0].iov_len) }
    } else {
        #[cfg(target_os = "linux")]
        if is_tcp {
            // SAFETY: caller guarantees `fd` is live and `iovs` points to initialized buffers.
            return unsafe { send_tcp_iovs(fd, iovs) };
        }
        #[cfg(not(target_os = "linux"))]
        let _ = is_tcp;
        // SAFETY: caller guarantees `fd` is live and `iovs` is valid for the call duration.
        unsafe { libc::writev(fd, iovs.as_ptr(), iovs.len() as libc::c_int) }
    }
}

/// Drain queued express control frames from `r.ctrl_tx_slots` onto `fd` and publish `ctrl_tx_head`.
#[allow(clippy::too_many_arguments)]
pub(super) fn drain_ctrl_tx(
    fd: RawFd,
    is_tcp: bool,
    r: &DirectRings,
    ctrl_tx_h: &mut usize,
    ctrl_tx_t: usize,
    ctrl_encoded_t: &mut usize,
    eof: bool,
    tx_closed: &mut bool,
    tx_blocked: &mut bool,
    completed_bytes: &mut u64,
    progressed: &mut bool,
) -> Result<()> {
    while !*tx_closed && *ctrl_tx_h != ctrl_tx_t {
        let count = ctrl_tx_t.wrapping_sub(*ctrl_tx_h).min(TX_WRITEV_IOVS);
        let batch_end = ctrl_tx_h.wrapping_add(count);
        while {
            let rem = batch_end.wrapping_sub(*ctrl_encoded_t);
            rem > 0 && rem <= CTRL_RING_CAP
        } {
            let idx = *ctrl_encoded_t & (CTRL_RING_CAP - 1);
            // SAFETY: Worker exclusively reads header/payload and writes header+CRC in
            // ctrl_tx_slots[idx] between ctrl_encoded_t and ctrl_tx_tail published by Service.
            let slot = unsafe { &mut *r.ctrl_tx_slots[idx].get() };
            let h = slot.header;
            let (start, wire_len) = Packet::encode_header_and_crc_at(&mut slot.frame, HEADER, &h)?;
            slot.start = start;
            slot.wire_len = wire_len;
            slot.written = 0;
            *ctrl_encoded_t = ctrl_encoded_t.wrapping_add(1);
        }
        let n = if count == 1 {
            let idx = *ctrl_tx_h & (CTRL_RING_CAP - 1);
            // SAFETY: Worker exclusively owns slots in [ctrl_tx_h..ctrl_tx_t).
            let slot = unsafe { &*r.ctrl_tx_slots[idx].get() };
            let rem = slot.wire_len - slot.written;
            // SAFETY: slot.frame stays live and immutable until ctrl_tx_head advances past idx.
            let ptr = unsafe { slot.frame.as_ptr().add(slot.start + slot.written) };
            // SAFETY: ptr..ptr+rem points into live slot.frame for the call duration.
            unsafe { write_contiguous(fd, is_tcp, ptr, rem) }
        } else {
            let mut iovs = [libc::iovec {
                iov_base: std::ptr::null_mut(),
                iov_len: 0,
            }; TX_WRITEV_IOVS];
            for (k, iov) in iovs[..count].iter_mut().enumerate() {
                let idx = ctrl_tx_h.wrapping_add(k) & (CTRL_RING_CAP - 1);
                // SAFETY: Worker exclusively owns slots in [ctrl_tx_h..ctrl_tx_t).
                let slot = unsafe { &*r.ctrl_tx_slots[idx].get() };
                let rem = slot.wire_len - slot.written;
                // SAFETY: slot.frame stays live and immutable until ctrl_tx_head advances past idx.
                iov.iov_base = unsafe { slot.frame.as_ptr().add(slot.start + slot.written) }
                    .cast_mut()
                    .cast();
                iov.iov_len = rem;
            }
            // SAFETY: iovs[..count] point to live buffers inside CtrlTxSlots for the call duration.
            unsafe { write_iovs(fd, is_tcp, &iovs[..count]) }
        };
        if n == 0 {
            return Err(Error::Disconnected);
        }
        if n < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            if err.kind() == std::io::ErrorKind::WouldBlock {
                *tx_blocked = true;
                break;
            }
            if eof && matches!(err.raw_os_error(), Some(libc::EPIPE | libc::ECONNRESET)) {
                *tx_closed = true;
                break;
            }
            return Err(err.into());
        }
        let mut rem_written = n as usize;
        while rem_written > 0 && *ctrl_tx_h != ctrl_tx_t {
            let idx = *ctrl_tx_h & (CTRL_RING_CAP - 1);
            // SAFETY: Worker exclusively updates slot.written until advancing ctrl_tx_head.
            let slot = unsafe { &mut *r.ctrl_tx_slots[idx].get() };
            let total = slot.wire_len;
            let need = total - slot.written;
            if rem_written >= need {
                rem_written -= need;
                *completed_bytes += total as u64;
                *ctrl_tx_h = ctrl_tx_h.wrapping_add(1);
            } else {
                slot.written += rem_written;
                rem_written = 0;
            }
        }
        *progressed = true;
    }
    if *ctrl_tx_h != r.ctrl_tx_head.val.load(Ordering::Relaxed) {
        r.ctrl_tx_head.val.store(*ctrl_tx_h, Ordering::Release);
    }
    Ok(())
}

/// Issue one bounded bulk `writev`/`sendmsg` batch from `r.tx_slots` (preserving zero-copy `ext`).
#[allow(clippy::too_many_arguments)]
pub(super) fn drain_bulk_tx(
    fd: RawFd,
    is_tcp: bool,
    r: &DirectRings,
    tx_h: &mut usize,
    tx_t: usize,
    encoded_t: &mut usize,
    bulk_mid_frame: bool,
    eof: bool,
    tx_closed: &mut bool,
    tx_blocked: &mut bool,
    completed_bytes: &mut u64,
    progressed: &mut bool,
) -> Result<()> {
    let max_frames = if bulk_mid_frame {
        1
    } else {
        BULK_WRITEV_FRAMES
    };
    let count = tx_t.wrapping_sub(*tx_h).min(max_frames);
    let batch_end = tx_h.wrapping_add(count);
    while {
        let rem = batch_end.wrapping_sub(*encoded_t);
        rem > 0 && rem <= TX_RING_CAP
    } {
        let idx = *encoded_t & (TX_RING_CAP - 1);
        // SAFETY: Worker exclusively reads header/payload and writes header+CRC in
        // tx_slots[idx] between encoded_t and tx_tail published by Service.
        let slot = unsafe { &mut *r.tx_slots[idx].get() };
        let h = slot.header;
        if slot.ext.is_some() {
            let (start, hdr_len) = Packet::encode_header_only_at(&mut slot.frame, HEADER, &h)?;
            slot.start = start;
            slot.hdr_len = hdr_len;
            slot.wire_len = hdr_len + slot.payload_len;
        } else {
            let (start, wire_len) = Packet::encode_header_and_crc_at(&mut slot.frame, HEADER, &h)?;
            slot.start = start;
            slot.hdr_len = wire_len;
            slot.wire_len = wire_len;
        }
        slot.written = 0;
        *encoded_t = encoded_t.wrapping_add(1);
    }
    let single_contiguous = count == 1 && {
        let idx = *tx_h & (TX_RING_CAP - 1);
        // SAFETY: Worker exclusively owns slots in [tx_h..tx_t).
        unsafe { (*r.tx_slots[idx].get()).ext.is_none() }
    };
    let n = if single_contiguous {
        let idx = *tx_h & (TX_RING_CAP - 1);
        // SAFETY: Worker exclusively owns slots in [tx_h..tx_t).
        let slot = unsafe { &*r.tx_slots[idx].get() };
        let rem = slot.wire_len - slot.written;
        // SAFETY: slot.frame stays live and immutable until tx_head advances past idx.
        let ptr = unsafe { slot.frame.as_ptr().add(slot.start + slot.written) };
        // SAFETY: ptr..ptr+rem points into live slot.frame for the call duration.
        unsafe { write_contiguous(fd, is_tcp, ptr, rem) }
    } else {
        const MAX_BULK_IOVS: usize = BULK_WRITEV_FRAMES * 2;
        let mut iovs = [libc::iovec {
            iov_base: std::ptr::null_mut(),
            iov_len: 0,
        }; MAX_BULK_IOVS];
        let mut iov_n = 0usize;
        for k in 0..count {
            let idx = tx_h.wrapping_add(k) & (TX_RING_CAP - 1);
            // SAFETY: Worker exclusively owns slots in [tx_h..tx_t).
            let slot = unsafe { &*r.tx_slots[idx].get() };
            if let Some(ext) = slot.ext.as_ref() {
                if slot.written < slot.hdr_len {
                    // SAFETY: header slice [start+written..start+hdr_len] lives in slot.frame.
                    let ptr = unsafe { slot.frame.as_ptr().add(slot.start + slot.written) };
                    iovs[iov_n] = libc::iovec {
                        iov_base: ptr.cast_mut().cast(),
                        iov_len: slot.hdr_len - slot.written,
                    };
                    iov_n += 1;
                }
                let payload_off = slot.written.saturating_sub(slot.hdr_len);
                let payload_rem = ext.len().saturating_sub(payload_off);
                if payload_rem > 0 {
                    // SAFETY: `ext` keeps the MR mapping live and readable until dropped after writev.
                    let ptr = unsafe { ext.as_ptr().add(payload_off) };
                    iovs[iov_n] = libc::iovec {
                        iov_base: ptr.cast_mut().cast(),
                        iov_len: payload_rem,
                    };
                    iov_n += 1;
                }
            } else {
                let rem = slot.wire_len - slot.written;
                // SAFETY: slot.frame stays live and immutable until tx_head advances past idx.
                let ptr = unsafe { slot.frame.as_ptr().add(slot.start + slot.written) };
                iovs[iov_n] = libc::iovec {
                    iov_base: ptr.cast_mut().cast(),
                    iov_len: rem,
                };
                iov_n += 1;
            }
        }
        // SAFETY: iovs[..iov_n] point to live slot/TxBufferRef ranges for the call duration.
        unsafe { write_iovs(fd, is_tcp, &iovs[..iov_n]) }
    };
    if n == 0 {
        return Err(Error::Disconnected);
    }
    if n < 0 {
        let err = std::io::Error::last_os_error();
        if err.kind() == std::io::ErrorKind::WouldBlock {
            *tx_blocked = true;
        } else if err.kind() != std::io::ErrorKind::Interrupted {
            if eof && matches!(err.raw_os_error(), Some(libc::EPIPE | libc::ECONNRESET)) {
                *tx_closed = true;
            } else {
                return Err(err.into());
            }
        }
    } else {
        let mut rem_written = n as usize;
        while rem_written > 0 && *tx_h != tx_t {
            let idx = *tx_h & (TX_RING_CAP - 1);
            // SAFETY: Worker exclusively updates slot.written and drops ext before advancing tx_head.
            let slot = unsafe { &mut *r.tx_slots[idx].get() };
            let total = slot.wire_len;
            let need = total - slot.written;
            if rem_written >= need {
                rem_written -= need;
                slot.ext = None;
                slot.written = 0;
                *completed_bytes += total as u64;
                *tx_h = tx_h.wrapping_add(1);
            } else {
                slot.written += rem_written;
                rem_written = 0;
            }
        }
        *progressed = true;
    }
    Ok(())
}

pub(super) struct RxTarget<'a> {
    pub(super) head: &'a AlignedIndex,
    pub(super) slots: &'a [UnsafeCell<DirectRxSlot>],
    pub(super) ring_cap: usize,
    pub(super) slab_base: usize,
    pub(super) slab_count: usize,
    pub(super) slab_bytes: usize,
    pub(super) max_iters: usize,
}

#[allow(clippy::too_many_arguments)]
pub(super) fn drain_rx_slabs(
    fd: RawFd,
    quickack: bool,
    r: &DirectRings,
    target: RxTarget<'_>,
    framer: &mut Framer,
    cur_rel: &mut usize,
    rx_t: &mut usize,
    eof: &mut bool,
    pushed_rx: &mut bool,
    progressed: &mut bool,
) -> Result<()> {
    let slab_base = target.slab_base;
    let slab_count = target.slab_count;
    let slab_bytes = target.slab_bytes;
    let ring_cap = target.ring_cap;
    let extract = |framer: &mut Framer,
                   abs_slab: usize,
                   rx_t: &mut usize,
                   pushed_rx: &mut bool,
                   progressed: &mut bool|
     -> Result<()> {
        // SAFETY: Worker already initialized [0..framer.end()] and will not mutate any
        // byte of a published frame until `slab_live[abs_slab]` drops back to 0.
        let slab_view = unsafe {
            std::slice::from_raw_parts(r.rx_slabs[abs_slab][0].get() as *const u8, slab_bytes)
        };
        let base_ptr = slab_view.as_ptr() as usize;
        let mut cached_rx_h = target.head.val.load(Ordering::Acquire);
        let mut added = 0usize;
        loop {
            if rx_t.wrapping_sub(cached_rx_h) >= ring_cap {
                cached_rx_h = target.head.val.load(Ordering::Acquire);
                if rx_t.wrapping_sub(cached_rx_h) >= ring_cap {
                    break;
                }
            }
            let frame = match framer.frame(slab_view) {
                Ok(Some(f)) => f,
                Ok(None) => break,
                Err(e) => {
                    if added > 0 {
                        r.slab_live[abs_slab]
                            .val
                            .fetch_add(added, Ordering::Relaxed);
                    }
                    return Err(e);
                }
            };
            let (header, payload) = frame;
            let idx = *rx_t & (ring_cap - 1);
            let len = payload.len();
            let off = if len == 0 {
                0
            } else {
                payload.as_ptr() as usize - base_ptr
            };
            // SAFETY: Worker exclusively writes free target.slots[idx] before advancing tail.
            let slot = unsafe { &mut *target.slots[idx].get() };
            slot.kind = RxKind::Frame;
            slot.slab = abs_slab;
            slot.start = off;
            slot.len = len;
            slot.header = header;
            added += 1;
            framer.consume();
            *rx_t = rx_t.wrapping_add(1);
            *pushed_rx = true;
            *progressed = true;
        }
        if added > 0 {
            r.slab_live[abs_slab]
                .val
                .fetch_add(added, Ordering::Relaxed);
        }
        Ok(())
    };

    if *eof {
        return Ok(());
    }
    let mut slab_rotated = true;
    for _ in 0..target.max_iters {
        let abs_cur = slab_base + *cur_rel;
        extract(framer, abs_cur, rx_t, pushed_rx, progressed)?;
        let mut can_read = true;
        if slab_bytes - framer.end() < MAX_FRAME {
            if framer.is_empty() && r.slab_live[abs_cur].val.load(Ordering::Acquire) == 0 {
                // SAFETY: tail is empty and slab_live == 0, so zero live reads exist on abs_cur.
                let cur = unsafe {
                    std::slice::from_raw_parts_mut(r.rx_slabs[abs_cur][0].get(), slab_bytes)
                };
                framer.compact(cur);
            } else {
                let next_rel = (*cur_rel + 1) % slab_count;
                let abs_next = slab_base + next_rel;
                if r.slab_live[abs_next].val.load(Ordering::Acquire) == 0 {
                    // SAFETY: Worker owns [framer.start..framer.end] of abs_cur and all of
                    // abs_next because slab_live[abs_next] == 0.
                    unsafe {
                        let cur = std::slice::from_raw_parts(
                            r.rx_slabs[abs_cur][0].get() as *const u8,
                            slab_bytes,
                        );
                        let dst = std::slice::from_raw_parts_mut(
                            r.rx_slabs[abs_next][0].get(),
                            slab_bytes,
                        );
                        framer.move_tail_to(cur, dst)?;
                    }
                    *cur_rel = next_rel;
                } else {
                    can_read = false;
                }
            }
        }
        if !can_read || !slab_rotated {
            break;
        }
        slab_rotated = false;
        let abs_cur = slab_base + *cur_rel;
        let end = framer.end();
        if end < slab_bytes {
            // SAFETY: Only Worker writes [end..slab_bytes]; Service only reads published frames.
            let n =
                unsafe { libc::read(fd, r.rx_slabs[abs_cur][end].get().cast(), slab_bytes - end) };
            if n == 0 {
                *eof = true;
                if !framer.is_empty() {
                    return Err(Error::Protocol("EOF inside stream frame"));
                }
                break;
            }
            if n < 0 {
                let err = std::io::Error::last_os_error();
                if !matches!(
                    err.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted
                ) {
                    return Err(err.into());
                }
            } else {
                if quickack && n < 4096 {
                    crate::usb4_ip::rearm_quickack(fd);
                }
                framer.filled(n as usize, slab_bytes)?;
                *progressed = true;
            }
        }
        extract(framer, abs_cur, rx_t, pushed_rx, progressed)?;
        if slab_bytes - framer.end() < MAX_FRAME
            && rx_t.wrapping_sub(target.head.val.load(Ordering::Acquire)) < ring_cap
        {
            slab_rotated = true;
        }
    }
    Ok(())
}
