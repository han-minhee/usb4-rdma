use crate::os::{drain_fd, wait_fds, wake_fd};
use crate::{Event, StreamTransport};
use std::{
    collections::VecDeque,
    os::fd::{AsRawFd, RawFd},
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering, fence},
    },
    time::{Duration, Instant},
};
use usb4_proto::{
    Error, Result,
    framer::Framer,
    protocol::{CHUNK, HEADER, MAX_FRAME, Packet},
};

use super::*;

pub(super) struct WaitSpec<'a> {
    pub(super) tx_wake: RawFd,
    pub(super) link_fd: Option<RawFd>,
    pub(super) want_rx: bool,
    pub(super) want_tx: bool,
    pub(super) tx_blocked: bool,
    pub(super) worker_sleeping: &'a AtomicBool,
    pub(super) tx_head: &'a AlignedIndex,
    pub(super) tx_tail: &'a AlignedIndex,
    pub(super) ctrl_tx_head: Option<&'a AlignedIndex>,
    pub(super) ctrl_tx_tail: Option<&'a AlignedIndex>,
    pub(super) stop: &'a AtomicBool,
    pub(super) idle_polls: u32,
}

pub(super) enum WaitOutcome {
    Idle,
    Ready,
    LinkReadable,
}

/// Block briefly on TX wake eventfd (and optional link FD) after the idle spin window expires.
pub(super) fn wait_for_work(spec: WaitSpec<'_>) -> Result<WaitOutcome> {
    spec.worker_sleeping.store(true, Ordering::SeqCst);
    fence(Ordering::SeqCst);
    let has_new_ctrl = !spec.tx_blocked
        && spec
            .ctrl_tx_head
            .zip(spec.ctrl_tx_tail)
            .is_some_and(|(h, t)| h.val.load(Ordering::Acquire) != t.val.load(Ordering::Acquire));
    let has_new_tx = has_new_ctrl
        || (!spec.tx_blocked
            && spec.tx_head.val.load(Ordering::Acquire)
                != spec.tx_tail.val.load(Ordering::Acquire));
    if has_new_tx || spec.stop.load(Ordering::Acquire) {
        spec.worker_sleeping.store(false, Ordering::Relaxed);
        return Ok(WaitOutcome::Ready);
    }
    let mut link_events = 0;
    if spec.want_rx {
        link_events |= libc::POLLIN;
    }
    if spec.want_tx {
        link_events |= libc::POLLOUT;
    }
    let mut fds = [
        libc::pollfd {
            fd: spec.tx_wake,
            events: libc::POLLIN,
            revents: 0,
        },
        libc::pollfd {
            fd: spec.link_fd.unwrap_or(-1),
            events: link_events,
            revents: 0,
        },
    ];
    let use_link = spec.link_fd.is_some() && link_events != 0;
    let nfds = if use_link { 2 } else { 1 };
    let timeout = if use_link {
        Duration::from_millis(10)
    } else if spec.link_fd.is_some() {
        Duration::from_millis(1)
    } else if spec.idle_polls < 5000 {
        Duration::from_micros(10)
    } else {
        Duration::from_micros(25)
    };
    let ready = wait_fds(&mut fds[..nfds], timeout)?;
    spec.worker_sleeping.store(false, Ordering::Release);
    if ready == 0 {
        return Ok(WaitOutcome::Idle);
    }
    if use_link {
        let rev = fds[1].revents;
        if (rev & (libc::POLLERR | libc::POLLNVAL)) != 0
            || ((rev & libc::POLLHUP) != 0 && (rev & libc::POLLIN) == 0)
        {
            return Err(std::io::Error::from_raw_os_error(libc::EPIPE).into());
        }
    }
    if (fds[0].revents & libc::POLLIN) != 0 {
        drain_fd(spec.tx_wake);
    }
    if use_link && (fds[1].revents & libc::POLLIN) != 0 {
        return Ok(WaitOutcome::LinkReadable);
    }
    Ok(WaitOutcome::Ready)
}

pub(super) fn take_error(error: &AtomicBool, cause: &Mutex<Option<Error>>) -> Result<()> {
    if error.load(Ordering::Acquire) {
        return Err(cause.lock().unwrap().take().unwrap_or(Error::Disconnected));
    }
    Ok(())
}

pub(super) fn worker_loop(
    backend: &mut dyn StreamTransport,
    r: &SharedRings,
    spin_us: u64,
) -> Result<()> {
    let budget = Duration::from_micros(spin_us);
    let mut active = Instant::now();
    let mut spinning = true;
    let link_fd = backend.raw_fd();
    let busy_poll = link_fd.is_none();
    let userspace_spin = backend.spins_in_userspace();
    let tx_wake = r.tx_wake.read_fd();
    let rx_wake = r.rx_wake.write_fd();
    let mut idle_spins: u32 = 0;
    let mut idle_polls: u32 = 0;
    let mut pending_ids = VecDeque::with_capacity(RING_CAP);

    while !r.stop.load(Ordering::Acquire) {
        let mut progressed = false;

        let mut tx_h = r.tx_head.val.load(Ordering::Relaxed);
        let tx_t = r.tx_tail.val.load(Ordering::Acquire);
        let mut submitted_any = false;
        while tx_h != tx_t && pending_ids.len() < RING_CAP && backend.can_submit_direct() {
            let idx = tx_h & (RING_CAP - 1);
            // SAFETY: Worker exclusively reads slots between tx_head and tx_tail.
            let slot = unsafe { &*r.tx_slots[idx].get() };
            let header = slot.header;
            let len = slot.len;
            let payload = &slot.payload[..len];
            let res = backend.try_submit_with(&header, &mut |out| {
                out.copy_from_slice(payload);
                Ok(())
            })?;
            let Some(id) = res else { break };
            pending_ids.push_back((id, slot.id));
            tx_h = tx_h.wrapping_add(1);
            submitted_any = true;
            progressed = true;
        }
        if submitted_any {
            r.tx_head.val.store(tx_h, Ordering::Release);
        }
        backend.flush()?;

        // An empty RX read spins in busy-poll mode. Flush queued TX first.
        if busy_poll
            && submitted_any
            && r.tx_tail.val.load(Ordering::Acquire) != tx_h
            && backend.can_submit_direct()
        {
            idle_spins = 0;
            spinning = true;
            active = Instant::now();
            continue;
        }

        let rx_h = r.rx_head.val.load(Ordering::Acquire);
        let start_rx_t = r.rx_tail.val.load(Ordering::Relaxed);
        let avail_rx = RING_CAP
            .saturating_sub(start_rx_t.wrapping_sub(rx_h))
            .min(64);
        let mut pushed_rx = false;
        if avail_rx > 0 {
            let rx_t = std::cell::Cell::new(start_rx_t);
            let pushed = std::cell::Cell::new(false);
            let mut on_rx =
                |h: usb4_proto::protocol::FrameHeader, payload: &[u8]| -> Result<bool> {
                    if payload.len() > CHUNK {
                        return Ok(false);
                    }
                    let cur = rx_t.get();
                    let idx = cur & (RING_CAP - 1);
                    // SAFETY: Worker exclusively writes free rx_slots[cur] within avail_rx
                    // before publishing rx_tail.
                    let slot = unsafe { &mut *r.rx_slots[idx].get() };
                    slot.kind = RxKind::Frame;
                    slot.header = h;
                    slot.len = payload.len();
                    slot.payload[..payload.len()].copy_from_slice(payload);
                    rx_t.set(cur.wrapping_add(1));
                    pushed.set(true);
                    Ok(true)
                };
            let mut on_event = |ev: Event| -> Result<()> {
                let cur = rx_t.get();
                let idx = cur & (RING_CAP - 1);
                // SAFETY: Worker exclusively writes free rx_slots[cur] within avail_rx
                // before publishing rx_tail.
                let slot = unsafe { &mut *r.rx_slots[idx].get() };
                match ev {
                    Event::Sent(id, bytes) => {
                        let (expected, outer) = pending_ids
                            .pop_front()
                            .ok_or(Error::Protocol("unexpected link completion"))?;
                        if id != expected {
                            return Err(Error::Protocol("link completion order"));
                        }
                        slot.id = outer;
                        slot.kind = RxKind::Sent;
                        slot.len = bytes;
                    }
                    Event::Received(p) => {
                        let d = p.data();
                        slot.kind = RxKind::Frame;
                        slot.header = p.header;
                        slot.len = d.len();
                        slot.payload[..d.len()].copy_from_slice(d);
                    }
                    Event::Closed => {
                        slot.kind = RxKind::Closed;
                    }
                }
                rx_t.set(cur.wrapping_add(1));
                pushed.set(true);
                Ok(())
            };
            let batch_res = backend.poll_fast_batch(avail_rx, &mut on_rx, &mut on_event);
            if pushed.get() {
                r.rx_tail.val.store(rx_t.get(), Ordering::Release);
                fence(Ordering::SeqCst);
                if r.service_sleeping.load(Ordering::Relaxed) {
                    wake_fd(rx_wake);
                }
                pushed_rx = true;
                progressed = true;
            }
            batch_res?;
        }
        let _ = pushed_rx;

        if progressed {
            idle_spins = 0;
            spinning = true;
            if r.tx_tail.val.load(Ordering::Acquire) == tx_h {
                active = Instant::now();
            }
            continue;
        }
        let rx_full = r
            .rx_tail
            .val
            .load(Ordering::Relaxed)
            .wrapping_sub(r.rx_head.val.load(Ordering::Acquire))
            >= RING_CAP;
        let tx_pending = backend.has_pending_tx();
        let tx_queued = tx_h != r.tx_tail.val.load(Ordering::Acquire);
        if spinning {
            idle_spins = idle_spins.wrapping_add(1);
            if (idle_spins & 31) != 0 || active.elapsed() < budget {
                if !busy_poll && !userspace_spin {
                    // Brief backoff so IRQ-driven streams do not hammer kernel read() -> mutex_trylock.
                    let iters = if idle_spins >= 16 { 32 } else { 8 };
                    for _ in 0..iters {
                        std::hint::spin_loop();
                        if r.tx_tail.val.load(Ordering::Acquire) != tx_h {
                            break;
                        }
                    }
                } else {
                    std::hint::spin_loop();
                }
                continue;
            }
            spinning = false;
            idle_spins = 0;
        }

        match wait_for_work(WaitSpec {
            tx_wake,
            link_fd,
            want_rx: !rx_full,
            want_tx: tx_pending,
            tx_blocked: tx_queued && !backend.can_submit_direct(),
            worker_sleeping: &r.worker_sleeping,
            tx_head: &r.tx_head,
            tx_tail: &r.tx_tail,
            ctrl_tx_head: None,
            ctrl_tx_tail: None,
            stop: &r.stop,
            idle_polls,
        })? {
            WaitOutcome::Idle => {
                idle_polls = idle_polls.saturating_add(1);
            }
            WaitOutcome::Ready => {
                idle_polls = 0;
                active = Instant::now();
                spinning = true;
            }
            WaitOutcome::LinkReadable => {
                idle_polls = 0;
                backend.drain_wake_fd();
                active = Instant::now();
                spinning = true;
            }
        }
    }
    Ok(())
}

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

pub(super) fn stream_worker_loop(
    file: &std::fs::File,
    r: &DirectRings,
    spin_us: u64,
    poll_ready: bool,
    is_tcp: bool,
) -> Result<()> {
    let fd = file.as_raw_fd();
    let quickack = is_tcp && crate::usb4_ip::quickack_enabled();
    let budget = Duration::from_micros(spin_us);
    let mut active = Instant::now();
    let mut spinning = true;
    let tx_wake = r.tx_wake.read_fd();
    let rx_wake = r.rx_wake.write_fd();
    let mut idle_spins: u32 = 0;
    let mut idle_polls: u32 = 0;
    let mut ctrl_encoded_t: usize = 0;
    let mut encoded_t: usize = 0;
    let mut framer = Framer::default();
    let mut cur_slab: usize = 0;
    let mut rx_t = r.rx_tail.val.load(Ordering::Relaxed);
    let mut eof = false;
    let mut tx_closed = false;
    let mut closed_pushed = false;

    while !r.stop.load(Ordering::Acquire) {
        let mut progressed = false;

        // Drain express control TX strictly before bulk TX unless a bulk frame is mid-write,
        // preventing partial-frame interleaving while keeping latency frames ahead of bulk queues.
        let mut ctrl_tx_h = r.ctrl_tx_head.val.load(Ordering::Relaxed);
        let ctrl_tx_t = r.ctrl_tx_tail.val.load(Ordering::Acquire);
        let mut tx_h = r.tx_head.val.load(Ordering::Relaxed);
        let tx_t = r.tx_tail.val.load(Ordering::Acquire);
        let mut tx_blocked = false;
        let mut completed_bytes: u64 = 0;

        let bulk_mid_frame = tx_h != tx_t && {
            let idx = tx_h & (TX_RING_CAP - 1);
            // SAFETY: Worker exclusively updates slot.written until advancing tx_head.
            unsafe { (*r.tx_slots[idx].get()).written > 0 }
        };

        if !bulk_mid_frame {
            while !tx_closed && ctrl_tx_h != ctrl_tx_t {
                let count = ctrl_tx_t.wrapping_sub(ctrl_tx_h).min(TX_WRITEV_IOVS);
                let batch_end = ctrl_tx_h.wrapping_add(count);
                while {
                    let rem = batch_end.wrapping_sub(ctrl_encoded_t);
                    rem > 0 && rem <= CTRL_RING_CAP
                } {
                    let idx = ctrl_encoded_t & (CTRL_RING_CAP - 1);
                    // SAFETY: Worker exclusively reads header/payload and writes header+CRC in
                    // ctrl_tx_slots[idx] between ctrl_encoded_t and ctrl_tx_tail published by Service.
                    let slot = unsafe { &mut *r.ctrl_tx_slots[idx].get() };
                    let h = slot.header;
                    let (start, wire_len) =
                        Packet::encode_header_and_crc_at(&mut slot.frame, HEADER, &h)?;
                    slot.start = start;
                    slot.wire_len = wire_len;
                    slot.written = 0;
                    ctrl_encoded_t = ctrl_encoded_t.wrapping_add(1);
                }
                let n = if count == 1 {
                    let idx = ctrl_tx_h & (CTRL_RING_CAP - 1);
                    // SAFETY: Worker exclusively owns slots in [ctrl_tx_h..ctrl_tx_t).
                    let slot = unsafe { &*r.ctrl_tx_slots[idx].get() };
                    let rem = slot.wire_len - slot.written;
                    #[cfg(target_os = "linux")]
                    if is_tcp {
                        let iov = libc::iovec {
                            // SAFETY: slot.frame stays live and immutable until ctrl_tx_head advances.
                            iov_base: unsafe { slot.frame.as_ptr().add(slot.start + slot.written) }
                                .cast_mut()
                                .cast(),
                            iov_len: rem,
                        };
                        // SAFETY: single live iovec buffer valid for duration of sendmsg.
                        unsafe { send_tcp_iovs(fd, std::slice::from_ref(&iov)) }
                    } else {
                        // SAFETY: slot.frame stays live and immutable until ctrl_tx_head advances past idx.
                        unsafe {
                            libc::write(
                                fd,
                                slot.frame.as_ptr().add(slot.start + slot.written).cast(),
                                rem,
                            )
                        }
                    }
                    #[cfg(not(target_os = "linux"))]
                    // SAFETY: slot.frame stays live and immutable until ctrl_tx_head advances past idx.
                    unsafe {
                        libc::write(
                            fd,
                            slot.frame.as_ptr().add(slot.start + slot.written).cast(),
                            rem,
                        )
                    }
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
                        iov.iov_base =
                            unsafe { slot.frame.as_ptr().add(slot.start + slot.written) }
                                .cast_mut()
                                .cast();
                        iov.iov_len = rem;
                    }
                    #[cfg(target_os = "linux")]
                    if is_tcp {
                        // SAFETY: iovs[..count] point to live buffers inside CtrlTxSlots.
                        unsafe { send_tcp_iovs(fd, &iovs[..count]) }
                    } else {
                        // SAFETY: iovs[..count] point to live buffers inside CtrlTxSlots for the call duration.
                        unsafe { libc::writev(fd, iovs.as_ptr(), count as libc::c_int) }
                    }
                    #[cfg(not(target_os = "linux"))]
                    // SAFETY: iovs[..count] point to live buffers inside CtrlTxSlots for the call duration.
                    unsafe {
                        libc::writev(fd, iovs.as_ptr(), count as libc::c_int)
                    }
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
                        tx_blocked = true;
                        break;
                    }
                    if eof && matches!(err.raw_os_error(), Some(libc::EPIPE | libc::ECONNRESET)) {
                        tx_closed = true;
                        break;
                    }
                    return Err(err.into());
                }
                let mut rem_written = n as usize;
                while rem_written > 0 && ctrl_tx_h != ctrl_tx_t {
                    let idx = ctrl_tx_h & (CTRL_RING_CAP - 1);
                    // SAFETY: Worker exclusively updates slot.written until advancing ctrl_tx_head.
                    let slot = unsafe { &mut *r.ctrl_tx_slots[idx].get() };
                    let total = slot.wire_len;
                    let need = total - slot.written;
                    if rem_written >= need {
                        rem_written -= need;
                        completed_bytes += total as u64;
                        ctrl_tx_h = ctrl_tx_h.wrapping_add(1);
                    } else {
                        slot.written += rem_written;
                        rem_written = 0;
                    }
                }
                progressed = true;
            }
            if ctrl_tx_h != r.ctrl_tx_head.val.load(Ordering::Relaxed) {
                r.ctrl_tx_head.val.store(ctrl_tx_h, Ordering::Release);
            }
        }

        // Issue at most one bounded bulk writev per loop iteration before re-checking express TX and RX.
        // If a bulk frame was left mid-write, finish that single frame before draining control so frames never interleave.
        if !tx_closed && !tx_blocked && (bulk_mid_frame || ctrl_tx_h == ctrl_tx_t) && tx_h != tx_t {
            let max_frames = if bulk_mid_frame {
                1
            } else {
                BULK_WRITEV_FRAMES
            };
            let count = tx_t.wrapping_sub(tx_h).min(max_frames);
            let batch_end = tx_h.wrapping_add(count);
            while {
                let rem = batch_end.wrapping_sub(encoded_t);
                rem > 0 && rem <= TX_RING_CAP
            } {
                let idx = encoded_t & (TX_RING_CAP - 1);
                // SAFETY: Worker exclusively reads header/payload and writes header+CRC in
                // tx_slots[idx] between encoded_t and tx_tail published by Service.
                let slot = unsafe { &mut *r.tx_slots[idx].get() };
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
                encoded_t = encoded_t.wrapping_add(1);
            }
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
                        let ptr =
                            // SAFETY: header slice [start+written..start+hdr_len] lives in slot.frame.
                            unsafe { slot.frame.as_ptr().add(slot.start + slot.written) };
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
            let n = if iov_n == 1 {
                #[cfg(target_os = "linux")]
                if is_tcp {
                    // SAFETY: single live iovec buffer valid for duration of sendmsg.
                    unsafe { send_tcp_iovs(fd, &iovs[..1]) }
                } else {
                    // SAFETY: single live iovec buffer valid for duration of write syscall.
                    unsafe { libc::write(fd, iovs[0].iov_base, iovs[0].iov_len) }
                }
                #[cfg(not(target_os = "linux"))]
                // SAFETY: single live iovec buffer valid for duration of write syscall.
                unsafe {
                    libc::write(fd, iovs[0].iov_base, iovs[0].iov_len)
                }
            } else {
                #[cfg(target_os = "linux")]
                if is_tcp {
                    // SAFETY: iovs[..iov_n] point to live slot/TxBufferRef ranges.
                    unsafe { send_tcp_iovs(fd, &iovs[..iov_n]) }
                } else {
                    // SAFETY: iovs[..iov_n] point to live slot/TxBufferRef ranges for the call duration.
                    unsafe { libc::writev(fd, iovs.as_ptr(), iov_n as libc::c_int) }
                }
                #[cfg(not(target_os = "linux"))]
                // SAFETY: iovs[..iov_n] point to live slot/TxBufferRef ranges for the call duration.
                unsafe {
                    libc::writev(fd, iovs.as_ptr(), iov_n as libc::c_int)
                }
            };
            if n == 0 {
                return Err(Error::Disconnected);
            }
            if n < 0 {
                let err = std::io::Error::last_os_error();
                if err.kind() == std::io::ErrorKind::WouldBlock {
                    tx_blocked = true;
                } else if err.kind() != std::io::ErrorKind::Interrupted {
                    if eof && matches!(err.raw_os_error(), Some(libc::EPIPE | libc::ECONNRESET)) {
                        tx_closed = true;
                    } else {
                        return Err(err.into());
                    }
                }
            } else {
                let mut rem_written = n as usize;
                while rem_written > 0 && tx_h != tx_t {
                    let idx = tx_h & (TX_RING_CAP - 1);
                    // SAFETY: Worker exclusively updates slot.written and drops ext before advancing tx_head.
                    let slot = unsafe { &mut *r.tx_slots[idx].get() };
                    let total = slot.wire_len;
                    let need = total - slot.written;
                    if rem_written >= need {
                        rem_written -= need;
                        slot.ext = None;
                        slot.written = 0;
                        completed_bytes += total as u64;
                        tx_h = tx_h.wrapping_add(1);
                    } else {
                        slot.written += rem_written;
                        rem_written = 0;
                    }
                }
                progressed = true;
            }
        }
        if completed_bytes > 0 {
            r.tx_completed_bytes
                .fetch_add(completed_bytes, Ordering::Release);
            r.tx_head.val.store(tx_h, Ordering::Release);
            fence(Ordering::SeqCst);
            if r.service_sleeping.load(Ordering::Relaxed) {
                wake_fd(rx_wake);
            }
        }

        let mut pushed_rx = false;
        let extract_complete = |framer: &mut Framer,
                                cur_slab: usize,
                                rx_t: &mut usize,
                                pushed_rx: &mut bool,
                                progressed: &mut bool|
         -> Result<()> {
            // SAFETY: Worker has already initialized [0..framer.end()] and will not mutate
            // any byte in a published frame until slab_live[cur_slab] returns to 0.
            let slab_view = unsafe {
                std::slice::from_raw_parts(
                    r.rx_slabs[cur_slab][0].get() as *const u8,
                    RX_SLAB_BYTES,
                )
            };
            let base_ptr = slab_view.as_ptr() as usize;
            let mut cached_rx_h = r.rx_head.val.load(Ordering::Acquire);
            let mut added = 0usize;
            loop {
                if rx_t.wrapping_sub(cached_rx_h) >= RING_CAP {
                    cached_rx_h = r.rx_head.val.load(Ordering::Acquire);
                    if rx_t.wrapping_sub(cached_rx_h) >= RING_CAP {
                        break;
                    }
                }
                let frame = match framer.frame(slab_view) {
                    Ok(Some(f)) => f,
                    Ok(None) => break,
                    Err(e) => {
                        if added > 0 {
                            r.slab_live[cur_slab]
                                .val
                                .fetch_add(added, Ordering::Relaxed);
                        }
                        return Err(e);
                    }
                };
                let (header, payload) = frame;
                let idx = *rx_t & (RING_CAP - 1);
                let len = payload.len();
                let off = if len == 0 {
                    0
                } else {
                    payload.as_ptr() as usize - base_ptr
                };
                // SAFETY: Worker exclusively writes free rx_slots[idx] before advancing rx_tail.
                let slot = unsafe { &mut *r.rx_slots[idx].get() };
                slot.kind = RxKind::Frame;
                slot.slab = cur_slab;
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
                r.slab_live[cur_slab]
                    .val
                    .fetch_add(added, Ordering::Relaxed);
            }
            Ok(())
        };

        if !eof {
            let mut slab_rotated = true;
            for _ in 0..8 {
                extract_complete(
                    &mut framer,
                    cur_slab,
                    &mut rx_t,
                    &mut pushed_rx,
                    &mut progressed,
                )?;
                let mut can_read = true;
                if RX_SLAB_BYTES - framer.end() < MAX_FRAME {
                    if framer.is_empty() && r.slab_live[cur_slab].val.load(Ordering::Acquire) == 0 {
                        // SAFETY: tail is empty and slab_live == 0, so zero live reads exist on cur_slab.
                        let cur = unsafe {
                            std::slice::from_raw_parts_mut(
                                r.rx_slabs[cur_slab][0].get(),
                                RX_SLAB_BYTES,
                            )
                        };
                        framer.compact(cur);
                    } else {
                        let next = (cur_slab + 1) % RX_SLAB_COUNT;
                        if r.slab_live[next].val.load(Ordering::Acquire) == 0 {
                            // SAFETY: Worker owns [framer.start..framer.end] of cur_slab and all of
                            // next_slab because slab_live[next] == 0.
                            unsafe {
                                let cur = std::slice::from_raw_parts(
                                    r.rx_slabs[cur_slab][0].get() as *const u8,
                                    RX_SLAB_BYTES,
                                );
                                let dst = std::slice::from_raw_parts_mut(
                                    r.rx_slabs[next][0].get(),
                                    RX_SLAB_BYTES,
                                );
                                framer.move_tail_to(cur, dst)?;
                            }
                            cur_slab = next;
                        } else {
                            can_read = false;
                        }
                    }
                }
                if !can_read || !slab_rotated {
                    break;
                }
                slab_rotated = false;
                let end = framer.end();
                if end < RX_SLAB_BYTES {
                    // SAFETY: Only Worker writes [end..RX_SLAB_BYTES]; Service only reads
                    // published frames strictly within [0..end).
                    let n = unsafe {
                        libc::read(
                            fd,
                            r.rx_slabs[cur_slab][end].get().cast(),
                            RX_SLAB_BYTES - end,
                        )
                    };
                    if n == 0 {
                        eof = true;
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
                        framer.filled(n as usize, RX_SLAB_BYTES)?;
                        progressed = true;
                    }
                }
                extract_complete(
                    &mut framer,
                    cur_slab,
                    &mut rx_t,
                    &mut pushed_rx,
                    &mut progressed,
                )?;
                if RX_SLAB_BYTES - framer.end() < MAX_FRAME
                    && rx_t.wrapping_sub(r.rx_head.val.load(Ordering::Acquire)) < RING_CAP
                {
                    slab_rotated = true;
                }
            }
        }
        if eof && !closed_pushed {
            r.closed.store(true, Ordering::Release);
            let rx_h = r.rx_head.val.load(Ordering::Acquire);
            if rx_t.wrapping_sub(rx_h) < RING_CAP {
                let idx = rx_t & (RING_CAP - 1);
                // SAFETY: Worker owns rx_slots[idx] prior to advancing rx_tail.
                let slot = unsafe { &mut *r.rx_slots[idx].get() };
                slot.kind = RxKind::Closed;
                rx_t = rx_t.wrapping_add(1);
                pushed_rx = true;
                closed_pushed = true;
                progressed = true;
            }
        }
        if pushed_rx {
            r.rx_tail.val.store(rx_t, Ordering::Release);
            fence(Ordering::SeqCst);
            if r.service_sleeping.load(Ordering::Relaxed) {
                wake_fd(rx_wake);
            }
        }
        if eof
            && closed_pushed
            && (tx_closed
                || (ctrl_tx_h == r.ctrl_tx_tail.val.load(Ordering::Acquire)
                    && tx_h == r.tx_tail.val.load(Ordering::Acquire)))
        {
            break;
        }

        let rx_full = rx_t.wrapping_sub(r.rx_head.val.load(Ordering::Acquire)) >= RING_CAP;
        let slabs_full = RX_SLAB_BYTES - framer.end() < MAX_FRAME
            && r.slab_live[(cur_slab + 1) % RX_SLAB_COUNT]
                .val
                .load(Ordering::Acquire)
                != 0;
        let want_rx = !eof && !rx_full && !slabs_full;
        let want_tx = !tx_closed
            && (ctrl_tx_h != r.ctrl_tx_tail.val.load(Ordering::Acquire)
                || tx_h != r.tx_tail.val.load(Ordering::Acquire));

        if progressed {
            idle_spins = 0;
            idle_polls = 0;
            spinning = true;
            if !want_tx {
                active = Instant::now();
            }
            continue;
        }
        if spinning {
            idle_spins = idle_spins.wrapping_add(1);
            if (idle_spins & 31) != 0 || active.elapsed() < budget {
                if poll_ready {
                    let iters = if idle_spins >= 16 { 32 } else { 8 };
                    for _ in 0..iters {
                        std::hint::spin_loop();
                        if !tx_blocked
                            && (r.ctrl_tx_tail.val.load(Ordering::Acquire) != ctrl_tx_h
                                || r.tx_tail.val.load(Ordering::Acquire) != tx_h)
                        {
                            break;
                        }
                    }
                } else {
                    let iters = if idle_spins >= 64 { 4 } else { 1 };
                    for _ in 0..iters {
                        std::hint::spin_loop();
                    }
                }
                continue;
            }
            spinning = false;
            idle_spins = 0;
        }

        match wait_for_work(WaitSpec {
            tx_wake,
            link_fd: poll_ready.then_some(fd),
            want_rx,
            want_tx,
            tx_blocked,
            worker_sleeping: &r.worker_sleeping,
            tx_head: &r.tx_head,
            tx_tail: &r.tx_tail,
            ctrl_tx_head: Some(&r.ctrl_tx_head),
            ctrl_tx_tail: Some(&r.ctrl_tx_tail),
            stop: &r.stop,
            idle_polls,
        })? {
            WaitOutcome::Idle => {
                idle_polls = idle_polls.saturating_add(1);
            }
            WaitOutcome::Ready | WaitOutcome::LinkReadable => {
                idle_polls = 0;
                active = Instant::now();
                spinning = true;
            }
        }
    }
    Ok(())
}

struct DualWaitSpec<'a> {
    tx_wake: RawFd,
    ctrl_fd: RawFd,
    bulk_fd: RawFd,
    want_ctrl_rx: bool,
    want_ctrl_tx: bool,
    want_bulk_rx: bool,
    want_bulk_tx: bool,
    ctrl_tx_blocked: bool,
    bulk_tx_blocked: bool,
    worker_sleeping: &'a AtomicBool,
    tx_head: &'a AlignedIndex,
    tx_tail: &'a AlignedIndex,
    ctrl_tx_head: &'a AlignedIndex,
    ctrl_tx_tail: &'a AlignedIndex,
    stop: &'a AtomicBool,
}

/// Wait on `tx_wake`, the express control socket, and the bulk socket in a single
/// `ppoll` (Linux) or thread-local `kqueue` (macOS) syscall.
fn wait_for_dual_tcp_work(spec: DualWaitSpec<'_>) -> Result<WaitOutcome> {
    spec.worker_sleeping.store(true, Ordering::SeqCst);
    fence(Ordering::SeqCst);
    let has_new_ctrl = !spec.ctrl_tx_blocked
        && spec.ctrl_tx_head.val.load(Ordering::Acquire)
            != spec.ctrl_tx_tail.val.load(Ordering::Acquire);
    let has_new_bulk = !spec.bulk_tx_blocked
        && spec.tx_head.val.load(Ordering::Acquire) != spec.tx_tail.val.load(Ordering::Acquire);
    if has_new_ctrl || has_new_bulk || spec.stop.load(Ordering::Acquire) {
        spec.worker_sleeping.store(false, Ordering::Relaxed);
        return Ok(WaitOutcome::Ready);
    }
    let mut ctrl_ev = 0;
    if spec.want_ctrl_rx {
        ctrl_ev |= libc::POLLIN;
    }
    if spec.want_ctrl_tx {
        ctrl_ev |= libc::POLLOUT;
    }
    let mut bulk_ev = 0;
    if spec.want_bulk_rx {
        bulk_ev |= libc::POLLIN;
    }
    if spec.want_bulk_tx {
        bulk_ev |= libc::POLLOUT;
    }
    let mut fds = [
        libc::pollfd {
            fd: spec.tx_wake,
            events: libc::POLLIN,
            revents: 0,
        },
        libc::pollfd {
            fd: if ctrl_ev != 0 { spec.ctrl_fd } else { -1 },
            events: ctrl_ev,
            revents: 0,
        },
        libc::pollfd {
            fd: if bulk_ev != 0 { spec.bulk_fd } else { -1 },
            events: bulk_ev,
            revents: 0,
        },
    ];
    let timeout = if ctrl_ev != 0 || bulk_ev != 0 {
        Duration::from_millis(10)
    } else {
        Duration::from_millis(1)
    };
    let ready = wait_fds(&mut fds, timeout)?;
    spec.worker_sleeping.store(false, Ordering::Release);
    if ready == 0 {
        return Ok(WaitOutcome::Idle);
    }
    for (idx, active) in [(1, ctrl_ev != 0), (2, bulk_ev != 0)] {
        if active {
            let rev = fds[idx].revents;
            if (rev & (libc::POLLERR | libc::POLLNVAL)) != 0
                || ((rev & libc::POLLHUP) != 0 && (rev & libc::POLLIN) == 0)
            {
                return Err(std::io::Error::from_raw_os_error(libc::EPIPE).into());
            }
        }
    }
    if (fds[0].revents & libc::POLLIN) != 0 {
        drain_fd(spec.tx_wake);
    }
    if (fds[1].revents & libc::POLLIN) != 0 || (fds[2].revents & libc::POLLIN) != 0 {
        return Ok(WaitOutcome::LinkReadable);
    }
    Ok(WaitOutcome::Ready)
}

struct RxTarget<'a> {
    head: &'a AlignedIndex,
    slots: &'a [UnsafeCell<DirectRxSlot>],
    ring_cap: usize,
    slab_base: usize,
    slab_count: usize,
    slab_bytes: usize,
    max_iters: usize,
}

#[allow(clippy::too_many_arguments)]
fn drain_rx_slabs(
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

/// Zero-extra-thread dual-socket TCP worker: express `ctrl_tx_slots` and `ctrl_fd` RX run on
/// a dedicated TCP socket independent of bulk `SO_SNDBUF` backpressure or partial bulk writes.
pub(super) fn dual_tcp_worker_loop(
    bulk_file: &std::fs::File,
    ctrl_file: &std::fs::File,
    r: &DirectRings,
    spin_us: u64,
) -> Result<()> {
    let bulk_fd = bulk_file.as_raw_fd();
    let ctrl_fd = ctrl_file.as_raw_fd();
    let quickack = crate::usb4_ip::quickack_enabled();
    let budget = Duration::from_micros(spin_us);
    let mut active = Instant::now();
    let mut spinning = true;
    let tx_wake = r.tx_wake.read_fd();
    let rx_wake = r.rx_wake.write_fd();
    let mut idle_spins: u32 = 0;
    let mut ctrl_encoded_t: usize = 0;
    let mut encoded_t: usize = 0;
    let mut bulk_framer = Framer::default();
    let mut ctrl_framer = Framer::default();
    let mut bulk_cur: usize = 0;
    let mut ctrl_cur: usize = 0;
    let mut ctrl_rx_t = r.ctrl_rx_tail.val.load(Ordering::Relaxed);
    let mut rx_t = r.rx_tail.val.load(Ordering::Relaxed);
    let mut eof = false;
    let mut ctrl_tx_closed = false;
    let mut bulk_tx_closed = false;
    let mut closed_pushed = false;

    while !r.stop.load(Ordering::Acquire) {
        let mut progressed = false;
        let mut ctrl_tx_h = r.ctrl_tx_head.val.load(Ordering::Relaxed);
        let ctrl_tx_t = r.ctrl_tx_tail.val.load(Ordering::Acquire);
        let mut tx_h = r.tx_head.val.load(Ordering::Relaxed);
        let tx_t = r.tx_tail.val.load(Ordering::Acquire);
        let mut ctrl_tx_blocked = false;
        let mut bulk_tx_blocked = false;
        let mut completed_bytes: u64 = 0;

        // 1. Drain express control TX unconditionally on ctrl_fd (never blocked by bulk_fd).
        while !ctrl_tx_closed && ctrl_tx_h != ctrl_tx_t {
            let count = ctrl_tx_t.wrapping_sub(ctrl_tx_h).min(TX_WRITEV_IOVS);
            let batch_end = ctrl_tx_h.wrapping_add(count);
            while {
                let rem = batch_end.wrapping_sub(ctrl_encoded_t);
                rem > 0 && rem <= CTRL_RING_CAP
            } {
                let idx = ctrl_encoded_t & (CTRL_RING_CAP - 1);
                // SAFETY: Worker exclusively reads header/payload and writes header+CRC in
                // ctrl_tx_slots[idx] between ctrl_encoded_t and ctrl_tx_tail published by Service.
                let slot = unsafe { &mut *r.ctrl_tx_slots[idx].get() };
                let h = slot.header;
                let (start, wire_len) =
                    Packet::encode_header_and_crc_at(&mut slot.frame, HEADER, &h)?;
                slot.start = start;
                slot.wire_len = wire_len;
                slot.written = 0;
                ctrl_encoded_t = ctrl_encoded_t.wrapping_add(1);
            }
            let n = if count == 1 {
                let idx = ctrl_tx_h & (CTRL_RING_CAP - 1);
                // SAFETY: Worker exclusively owns slots in [ctrl_tx_h..ctrl_tx_t).
                let slot = unsafe { &*r.ctrl_tx_slots[idx].get() };
                let rem = slot.wire_len - slot.written;
                #[cfg(target_os = "linux")]
                {
                    let iov = libc::iovec {
                        // SAFETY: slot.frame stays live until ctrl_tx_head advances.
                        iov_base: unsafe { slot.frame.as_ptr().add(slot.start + slot.written) }
                            .cast_mut()
                            .cast(),
                        iov_len: rem,
                    };
                    // SAFETY: single live iovec buffer valid for duration of sendmsg.
                    unsafe { send_tcp_iovs(ctrl_fd, std::slice::from_ref(&iov)) }
                }
                #[cfg(not(target_os = "linux"))]
                // SAFETY: slot.frame stays live until ctrl_tx_head advances.
                unsafe {
                    libc::write(
                        ctrl_fd,
                        slot.frame.as_ptr().add(slot.start + slot.written).cast(),
                        rem,
                    )
                }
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
                    // SAFETY: slot.frame stays live until ctrl_tx_head advances.
                    iov.iov_base = unsafe { slot.frame.as_ptr().add(slot.start + slot.written) }
                        .cast_mut()
                        .cast();
                    iov.iov_len = rem;
                }
                #[cfg(target_os = "linux")]
                // SAFETY: iovs[..count] point to live buffers inside CtrlTxSlots.
                unsafe {
                    send_tcp_iovs(ctrl_fd, &iovs[..count])
                }
                #[cfg(not(target_os = "linux"))]
                // SAFETY: iovs[..count] point to live buffers inside CtrlTxSlots.
                unsafe {
                    libc::writev(ctrl_fd, iovs.as_ptr(), count as libc::c_int)
                }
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
                    ctrl_tx_blocked = true;
                    break;
                }
                if eof && matches!(err.raw_os_error(), Some(libc::EPIPE | libc::ECONNRESET)) {
                    ctrl_tx_closed = true;
                    break;
                }
                return Err(err.into());
            }
            let mut rem_written = n as usize;
            while rem_written > 0 && ctrl_tx_h != ctrl_tx_t {
                let idx = ctrl_tx_h & (CTRL_RING_CAP - 1);
                // SAFETY: Worker exclusively updates slot.written until advancing ctrl_tx_head.
                let slot = unsafe { &mut *r.ctrl_tx_slots[idx].get() };
                let total = slot.wire_len;
                let need = total - slot.written;
                if rem_written >= need {
                    rem_written -= need;
                    completed_bytes += total as u64;
                    ctrl_tx_h = ctrl_tx_h.wrapping_add(1);
                } else {
                    slot.written += rem_written;
                    rem_written = 0;
                }
            }
            progressed = true;
        }
        if ctrl_tx_h != r.ctrl_tx_head.val.load(Ordering::Relaxed) {
            r.ctrl_tx_head.val.store(ctrl_tx_h, Ordering::Release);
        }

        // 2. Issue one bounded bulk writev/sendmsg on bulk_fd (zero-copy TxBufferRef preserved).
        if !bulk_tx_closed && !bulk_tx_blocked && tx_h != tx_t {
            let bulk_mid = {
                let idx = tx_h & (TX_RING_CAP - 1);
                // SAFETY: Worker exclusively updates slot.written until advancing tx_head.
                unsafe { (*r.tx_slots[idx].get()).written > 0 }
            };
            let max_frames = if bulk_mid { 1 } else { BULK_WRITEV_FRAMES };
            let count = tx_t.wrapping_sub(tx_h).min(max_frames);
            let batch_end = tx_h.wrapping_add(count);
            while {
                let rem = batch_end.wrapping_sub(encoded_t);
                rem > 0 && rem <= TX_RING_CAP
            } {
                let idx = encoded_t & (TX_RING_CAP - 1);
                // SAFETY: Worker exclusively reads header/payload and writes header+CRC in tx_slots[idx].
                let slot = unsafe { &mut *r.tx_slots[idx].get() };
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
                encoded_t = encoded_t.wrapping_add(1);
            }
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
                        // SAFETY: header slice lives in slot.frame until tx_head advances.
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
                        // SAFETY: `ext` keeps the MR mapping live and readable until dropped.
                        let ptr = unsafe { ext.as_ptr().add(payload_off) };
                        iovs[iov_n] = libc::iovec {
                            iov_base: ptr.cast_mut().cast(),
                            iov_len: payload_rem,
                        };
                        iov_n += 1;
                    }
                } else {
                    let rem = slot.wire_len - slot.written;
                    // SAFETY: slot.frame stays live until tx_head advances.
                    let ptr = unsafe { slot.frame.as_ptr().add(slot.start + slot.written) };
                    iovs[iov_n] = libc::iovec {
                        iov_base: ptr.cast_mut().cast(),
                        iov_len: rem,
                    };
                    iov_n += 1;
                }
            }
            let n = if iov_n == 1 {
                #[cfg(target_os = "linux")]
                // SAFETY: single live iovec buffer valid for duration of sendmsg.
                unsafe {
                    send_tcp_iovs(bulk_fd, &iovs[..1])
                }
                #[cfg(not(target_os = "linux"))]
                // SAFETY: single live iovec buffer valid for duration of write syscall.
                unsafe {
                    libc::write(bulk_fd, iovs[0].iov_base, iovs[0].iov_len)
                }
            } else {
                #[cfg(target_os = "linux")]
                // SAFETY: iovs[..iov_n] point to live slot/TxBufferRef ranges.
                unsafe {
                    send_tcp_iovs(bulk_fd, &iovs[..iov_n])
                }
                #[cfg(not(target_os = "linux"))]
                // SAFETY: iovs[..iov_n] point to live slot/TxBufferRef ranges.
                unsafe {
                    libc::writev(bulk_fd, iovs.as_ptr(), iov_n as libc::c_int)
                }
            };
            if n == 0 {
                return Err(Error::Disconnected);
            }
            if n < 0 {
                let err = std::io::Error::last_os_error();
                if err.kind() == std::io::ErrorKind::WouldBlock {
                    bulk_tx_blocked = true;
                } else if err.kind() != std::io::ErrorKind::Interrupted {
                    if eof && matches!(err.raw_os_error(), Some(libc::EPIPE | libc::ECONNRESET)) {
                        bulk_tx_closed = true;
                    } else {
                        return Err(err.into());
                    }
                }
            } else {
                let mut rem_written = n as usize;
                while rem_written > 0 && tx_h != tx_t {
                    let idx = tx_h & (TX_RING_CAP - 1);
                    // SAFETY: Worker exclusively updates slot.written and drops ext before advancing tx_head.
                    let slot = unsafe { &mut *r.tx_slots[idx].get() };
                    let total = slot.wire_len;
                    let need = total - slot.written;
                    if rem_written >= need {
                        rem_written -= need;
                        slot.ext = None;
                        slot.written = 0;
                        completed_bytes += total as u64;
                        tx_h = tx_h.wrapping_add(1);
                    } else {
                        slot.written += rem_written;
                        rem_written = 0;
                    }
                }
                progressed = true;
            }
        }
        if completed_bytes > 0 {
            r.tx_completed_bytes
                .fetch_add(completed_bytes, Ordering::Release);
            r.tx_head.val.store(tx_h, Ordering::Release);
            fence(Ordering::SeqCst);
            if r.service_sleeping.load(Ordering::Relaxed) {
                wake_fd(rx_wake);
            }
        }

        // 3. Drain express control RX into ctrl_rx_slots ahead of bulk RX into rx_slots.
        let mut pushed_ctrl_rx = false;
        let mut pushed_bulk_rx = false;
        drain_rx_slabs(
            ctrl_fd,
            quickack,
            r,
            RxTarget {
                head: &r.ctrl_rx_head,
                slots: &r.ctrl_rx_slots,
                ring_cap: CTRL_RING_CAP,
                slab_base: RX_SLAB_COUNT,
                slab_count: CTRL_RX_SLAB_COUNT,
                slab_bytes: CTRL_RX_SLAB_BYTES,
                max_iters: 8,
            },
            &mut ctrl_framer,
            &mut ctrl_cur,
            &mut ctrl_rx_t,
            &mut eof,
            &mut pushed_ctrl_rx,
            &mut progressed,
        )?;
        drain_rx_slabs(
            bulk_fd,
            quickack,
            r,
            RxTarget {
                head: &r.rx_head,
                slots: &r.rx_slots,
                ring_cap: RING_CAP,
                slab_base: 0,
                slab_count: RX_SLAB_COUNT,
                slab_bytes: RX_SLAB_BYTES,
                max_iters: 2,
            },
            &mut bulk_framer,
            &mut bulk_cur,
            &mut rx_t,
            &mut eof,
            &mut pushed_bulk_rx,
            &mut progressed,
        )?;

        if eof && !closed_pushed {
            r.closed.store(true, Ordering::Release);
            let rx_h = r.rx_head.val.load(Ordering::Acquire);
            if rx_t.wrapping_sub(rx_h) < RING_CAP {
                let idx = rx_t & (RING_CAP - 1);
                // SAFETY: Worker owns rx_slots[idx] prior to advancing rx_tail.
                let slot = unsafe { &mut *r.rx_slots[idx].get() };
                slot.kind = RxKind::Closed;
                rx_t = rx_t.wrapping_add(1);
                pushed_bulk_rx = true;
                closed_pushed = true;
                progressed = true;
            }
        }
        if pushed_ctrl_rx {
            r.ctrl_rx_tail.val.store(ctrl_rx_t, Ordering::Release);
        }
        if pushed_bulk_rx {
            r.rx_tail.val.store(rx_t, Ordering::Release);
        }
        if pushed_ctrl_rx || pushed_bulk_rx {
            fence(Ordering::SeqCst);
            if r.service_sleeping.load(Ordering::Relaxed) {
                wake_fd(rx_wake);
            }
        }
        if eof
            && closed_pushed
            && ((ctrl_tx_closed || ctrl_tx_h == r.ctrl_tx_tail.val.load(Ordering::Acquire))
                && (bulk_tx_closed || tx_h == r.tx_tail.val.load(Ordering::Acquire)))
        {
            break;
        }

        let ctrl_rx_full =
            ctrl_rx_t.wrapping_sub(r.ctrl_rx_head.val.load(Ordering::Acquire)) >= CTRL_RING_CAP;
        let bulk_rx_full = rx_t.wrapping_sub(r.rx_head.val.load(Ordering::Acquire)) >= RING_CAP;
        let ctrl_slabs_full = CTRL_RX_SLAB_BYTES - ctrl_framer.end() < MAX_FRAME
            && r.slab_live[RX_SLAB_COUNT + (ctrl_cur + 1) % CTRL_RX_SLAB_COUNT]
                .val
                .load(Ordering::Acquire)
                != 0;
        let bulk_slabs_full = RX_SLAB_BYTES - bulk_framer.end() < MAX_FRAME
            && r.slab_live[(bulk_cur + 1) % RX_SLAB_COUNT]
                .val
                .load(Ordering::Acquire)
                != 0;
        let want_ctrl_rx = !eof && !ctrl_rx_full && !ctrl_slabs_full;
        let want_bulk_rx = !eof && !bulk_rx_full && !bulk_slabs_full;
        let want_ctrl_tx =
            !ctrl_tx_closed && ctrl_tx_h != r.ctrl_tx_tail.val.load(Ordering::Acquire);
        let want_bulk_tx = !bulk_tx_closed && tx_h != r.tx_tail.val.load(Ordering::Acquire);

        if progressed {
            idle_spins = 0;
            spinning = true;
            if !want_ctrl_tx && !want_bulk_tx {
                active = Instant::now();
            }
            continue;
        }
        if spinning {
            idle_spins = idle_spins.wrapping_add(1);
            if (idle_spins & 31) != 0 || active.elapsed() < budget {
                let iters = if idle_spins >= 16 { 32 } else { 8 };
                for _ in 0..iters {
                    std::hint::spin_loop();
                    if (!ctrl_tx_blocked && r.ctrl_tx_tail.val.load(Ordering::Acquire) != ctrl_tx_h)
                        || (!bulk_tx_blocked && r.tx_tail.val.load(Ordering::Acquire) != tx_h)
                    {
                        break;
                    }
                }
                continue;
            }
            spinning = false;
            idle_spins = 0;
        }

        match wait_for_dual_tcp_work(DualWaitSpec {
            tx_wake,
            ctrl_fd,
            bulk_fd,
            want_ctrl_rx,
            want_ctrl_tx,
            want_bulk_rx,
            want_bulk_tx,
            ctrl_tx_blocked,
            bulk_tx_blocked,
            worker_sleeping: &r.worker_sleeping,
            tx_head: &r.tx_head,
            tx_tail: &r.tx_tail,
            ctrl_tx_head: &r.ctrl_tx_head,
            ctrl_tx_tail: &r.ctrl_tx_tail,
            stop: &r.stop,
        })? {
            WaitOutcome::Idle => {}
            WaitOutcome::Ready | WaitOutcome::LinkReadable => {
                active = Instant::now();
                spinning = true;
            }
        }
    }
    Ok(())
}
