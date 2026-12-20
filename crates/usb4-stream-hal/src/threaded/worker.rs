use crate::os::{WakeChannel, drain_fd, wait_fds, wake_fd};
use crate::{Event, FastPoll, LinkCapabilities, StreamTransport};
use std::{
    cell::{Cell, UnsafeCell},
    collections::VecDeque,
    os::fd::{AsRawFd, RawFd},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering, fence},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};
use usb4_proto::{
    Error, Result,
    framer::Framer,
    protocol::{CHUNK, FrameHeader, HEADER, Kind, MAX_FRAME, Packet},
};

#[allow(unused_imports)]
use super::rings::*;
#[allow(unused_imports)]
use super::transport::*;
#[allow(unused_imports)]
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
    pub(super) stop: &'a AtomicBool,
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
    let has_new_tx = !spec.tx_blocked
        && spec.tx_head.val.load(Ordering::Acquire) != spec.tx_tail.val.load(Ordering::Acquire);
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
    let tx_wake = r.tx_wake.read_fd();
    let rx_wake = r.rx_wake.write_fd();
    let mut idle_spins: u32 = 0;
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

        let mut rx_t = r.rx_tail.val.load(Ordering::Relaxed);
        let mut pushed_rx = false;
        for _ in 0..64 {
            let rx_h = r.rx_head.val.load(Ordering::Acquire);
            if rx_t.wrapping_sub(rx_h) >= RING_CAP {
                break;
            }
            let idx = rx_t & (RING_CAP - 1);
            // SAFETY: Worker exclusively writes free rx_slots[rx_tail] before publishing rx_tail.
            let slot = unsafe { &mut *r.rx_slots[idx].get() };
            let mut delivered_inline = false;
            let mut fast_res = None;
            let fast = backend.poll_fast(&mut |h, payload| {
                if payload.len() > CHUNK {
                    return Ok(false);
                }
                slot.kind = RxKind::Frame;
                slot.header = h;
                slot.len = payload.len();
                slot.payload[..payload.len()].copy_from_slice(payload);
                delivered_inline = true;
                Ok(true)
            })?;
            if !delivered_inline {
                fast_res = Some(fast);
            }
            if delivered_inline {
                rx_t = rx_t.wrapping_add(1);
                pushed_rx = true;
                progressed = true;
                continue;
            }
            match fast_res.unwrap() {
                FastPoll::None => break,
                FastPoll::Delivered => unreachable!(),
                FastPoll::Event(Event::Sent(id, bytes)) => {
                    let (expected, outer) = pending_ids
                        .pop_front()
                        .ok_or(Error::Protocol("unexpected link completion"))?;
                    if id != expected {
                        return Err(Error::Protocol("link completion order"));
                    }
                    slot.id = outer;
                    slot.kind = RxKind::Sent;
                    slot.len = bytes;
                    rx_t = rx_t.wrapping_add(1);
                    pushed_rx = true;
                    progressed = true;
                }
                FastPoll::Event(Event::Received(p)) => {
                    let d = p.data();
                    slot.kind = RxKind::Frame;
                    slot.header = p.header;
                    slot.len = d.len();
                    slot.payload[..d.len()].copy_from_slice(d);
                    rx_t = rx_t.wrapping_add(1);
                    pushed_rx = true;
                    progressed = true;
                }
                FastPoll::Event(Event::Closed) => {
                    slot.kind = RxKind::Closed;
                    rx_t = rx_t.wrapping_add(1);
                    pushed_rx = true;
                    break;
                }
            }
        }
        if pushed_rx {
            r.rx_tail.val.store(rx_t, Ordering::Release);
            fence(Ordering::SeqCst);
            if r.service_sleeping.load(Ordering::Relaxed) {
                wake_fd(rx_wake);
            }
        }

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
                if !busy_poll {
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
            want_tx: tx_pending || tx_queued,
            tx_blocked: tx_pending && !backend.can_submit_direct(),
            worker_sleeping: &r.worker_sleeping,
            tx_head: &r.tx_head,
            tx_tail: &r.tx_tail,
            stop: &r.stop,
        })? {
            WaitOutcome::Idle => {}
            WaitOutcome::Ready => {
                active = Instant::now();
                spinning = true;
            }
            WaitOutcome::LinkReadable => {
                backend.drain_wake_fd();
                active = Instant::now();
                spinning = true;
            }
        }
    }
    Ok(())
}

pub(super) fn stream_worker_loop(
    file: &std::fs::File,
    r: &DirectRings,
    spin_us: u64,
    poll_ready: bool,
) -> Result<()> {
    let fd = file.as_raw_fd();
    let budget = Duration::from_micros(spin_us);
    let mut active = Instant::now();
    let mut spinning = true;
    let tx_wake = r.tx_wake.read_fd();
    let rx_wake = r.rx_wake.write_fd();
    let mut idle_spins: u32 = 0;
    let mut encoded_t: usize = 0;
    let mut framer = Framer::default();
    let mut cur_slab: usize = 0;
    let mut rx_t = r.rx_tail.val.load(Ordering::Relaxed);
    let mut eof = false;
    let mut tx_closed = false;
    let mut closed_pushed = false;

    while !r.stop.load(Ordering::Acquire) {
        let mut progressed = false;

        // Encode just before write/writev to keep frames hot in L2.
        let mut tx_h = r.tx_head.val.load(Ordering::Relaxed);
        let tx_t = r.tx_tail.val.load(Ordering::Acquire);
        let mut tx_blocked = false;
        let mut completed_bytes: u64 = 0;
        let mut tx_done_count = 0usize;
        while !tx_closed && tx_h != tx_t && tx_done_count < 4 {
            let count = tx_t.wrapping_sub(tx_h).min(TX_WRITEV_IOVS);
            let batch_end = tx_h.wrapping_add(count);
            while {
                let rem = batch_end.wrapping_sub(encoded_t);
                rem > 0 && rem <= RING_CAP
            } {
                let idx = encoded_t & (RING_CAP - 1);
                // SAFETY: Worker exclusively reads header/payload and writes header+CRC in
                // tx_slots[idx] between encoded_t and tx_tail published by Service.
                let slot = unsafe { &mut *r.tx_slots[idx].get() };
                let h = slot.header;
                let (start, wire_len) =
                    Packet::encode_header_and_crc_at(&mut slot.frame, HEADER, &h)?;
                slot.start = start;
                slot.wire_len = wire_len;
                slot.written = 0;
                encoded_t = encoded_t.wrapping_add(1);
            }
            let n = if count == 1 {
                let idx = tx_h & (RING_CAP - 1);
                // SAFETY: Worker exclusively owns slots in [tx_h..tx_t).
                let slot = unsafe { &*r.tx_slots[idx].get() };
                let total = slot.wire_len;
                let rem = total - slot.written;
                // SAFETY: slot.frame stays live and immutable until tx_head advances past idx.
                unsafe {
                    libc::write(
                        fd,
                        slot.frame.as_ptr().add(slot.start + slot.written).cast(),
                        rem,
                    )
                }
            } else {
                let mut iovs: [libc::iovec; TX_WRITEV_IOVS] = [libc::iovec {
                    iov_base: std::ptr::null_mut(),
                    iov_len: 0,
                }; TX_WRITEV_IOVS];
                for (k, iov) in iovs[..count].iter_mut().enumerate() {
                    let idx = tx_h.wrapping_add(k) & (RING_CAP - 1);
                    // SAFETY: Worker exclusively owns slots in [tx_h..tx_t).
                    let slot = unsafe { &*r.tx_slots[idx].get() };
                    let total = slot.wire_len;
                    let rem = total - slot.written;
                    // SAFETY: slot.frame stays live and immutable until tx_head advances past idx.
                    iov.iov_base = unsafe { slot.frame.as_ptr().add(slot.start + slot.written) }
                        .cast_mut()
                        .cast();
                    iov.iov_len = rem;
                }
                // SAFETY: iovs[..count] point to live buffers inside DirectTxSlots for the call duration.
                unsafe { libc::writev(fd, iovs.as_ptr(), count as libc::c_int) }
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
            while rem_written > 0 && tx_h != tx_t {
                let idx = tx_h & (RING_CAP - 1);
                // SAFETY: Worker exclusively updates slot.written until advancing tx_head.
                let slot = unsafe { &mut *r.tx_slots[idx].get() };
                let total = slot.wire_len;
                let need = total - slot.written;
                if rem_written >= need {
                    rem_written -= need;
                    completed_bytes += total as u64;
                    tx_h = tx_h.wrapping_add(1);
                } else {
                    slot.written += rem_written;
                    rem_written = 0;
                }
            }
            tx_done_count += 1;
            progressed = true;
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
                let off = payload.as_ptr() as usize - base_ptr;
                let len = payload.len();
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
        if eof && closed_pushed && (tx_closed || tx_h == r.tx_tail.val.load(Ordering::Acquire)) {
            break;
        }

        let rx_full = rx_t.wrapping_sub(r.rx_head.val.load(Ordering::Acquire)) >= RING_CAP;
        let slabs_full = RX_SLAB_BYTES - framer.end() < MAX_FRAME
            && r.slab_live[(cur_slab + 1) % RX_SLAB_COUNT]
                .val
                .load(Ordering::Acquire)
                != 0;
        let want_rx = !eof && !rx_full && !slabs_full;
        let want_tx = !tx_closed && tx_h != r.tx_tail.val.load(Ordering::Acquire);

        if progressed {
            idle_spins = 0;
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
                        if !tx_blocked && r.tx_tail.val.load(Ordering::Acquire) != tx_h {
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
