use super::super::*;
use super::wait::{WaitOutcome, WaitSpec, wait_for_work};
use crate::os::wake_fd;
use crate::{Event, StreamTransport};
use std::{
    collections::VecDeque,
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering, fence},
    },
    time::{Duration, Instant},
};
use usb4_proto::{Error, Result, protocol::CHUNK};

pub(in crate::threaded) fn take_error(
    error: &AtomicBool,
    cause: &Mutex<Option<Error>>,
) -> Result<()> {
    if error.load(Ordering::Acquire) {
        return Err(cause.lock().unwrap().take().unwrap_or(Error::Disconnected));
    }
    Ok(())
}

pub(in crate::threaded) fn worker_loop(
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
