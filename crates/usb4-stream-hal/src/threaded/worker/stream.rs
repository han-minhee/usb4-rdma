use super::super::*;
use super::io::{
    RxTarget, drain_bulk_tx, drain_ctrl_tx, drain_rx_slabs, publish_tx_completion, published_index,
};
use super::wait::{WaitOutcome, WaitSpec, wait_for_work};
use crate::os::wake_fd;
use std::{
    os::fd::AsRawFd,
    sync::atomic::{Ordering, fence},
    time::{Duration, Instant},
};
use usb4_proto::{Result, framer::Framer, protocol::MAX_FRAME};

pub(in crate::threaded) fn stream_worker_loop(
    file: &std::fs::File,
    r: &DirectRings,
    completions: &SlotEpochTracker,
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
        let (ctrl_tx_t, ctrl_doorbell) = published_index(&r.ctrl_tx_tail);
        let mut tx_h = r.tx_head.val.load(Ordering::Relaxed);
        let (tx_t, tx_doorbell) = published_index(&r.tx_tail);
        let mut tx_blocked = false;
        let mut completed_bytes: u64 = 0;

        let bulk_mid_frame = tx_h != tx_t && {
            let idx = tx_h & (TX_RING_CAP - 1);
            // SAFETY: Worker exclusively updates slot.written until advancing tx_head.
            unsafe { (*r.tx_slots[idx].get()).written > 0 }
        };

        if !bulk_mid_frame {
            drain_ctrl_tx(
                fd,
                is_tcp,
                r,
                &mut ctrl_tx_h,
                ctrl_tx_t,
                &mut ctrl_encoded_t,
                eof,
                &mut tx_closed,
                &mut tx_blocked,
                &mut completed_bytes,
                &mut progressed,
            )?;
        }

        // Issue at most one bounded bulk writev per loop iteration before re-checking express TX and RX.
        // If a bulk frame was left mid-write, finish that single frame before draining control so frames never interleave.
        if !tx_closed && !tx_blocked && (bulk_mid_frame || ctrl_tx_h == ctrl_tx_t) && tx_h != tx_t {
            drain_bulk_tx(
                fd,
                is_tcp,
                r,
                &mut tx_h,
                tx_t,
                &mut encoded_t,
                bulk_mid_frame,
                eof,
                &mut tx_closed,
                &mut tx_blocked,
                &mut completed_bytes,
                &mut progressed,
            )?;
        }
        if completed_bytes > 0 {
            // Publish the head first so producers can reuse freed slots without
            // waiting for completion bookkeeping, then record exact byte totals.
            r.tx_head.val.store(tx_h, Ordering::Release);
            publish_tx_completion(completions, r, completed_bytes);
            fence(Ordering::SeqCst);
            if r.service_sleeping.load(Ordering::Relaxed) {
                wake_fd(rx_wake);
            }
        }

        let mut pushed_rx = false;
        drain_rx_slabs(
            fd,
            quickack,
            r,
            RxTarget {
                head: &r.rx_head,
                slots: &r.rx_slots,
                ring_cap: RING_CAP,
                slab_base: 0,
                slab_count: RX_SLAB_COUNT,
                slab_bytes: RX_SLAB_BYTES,
                max_iters: 8,
            },
            &mut framer,
            &mut cur_slab,
            &mut rx_t,
            &mut eof,
            &mut pushed_rx,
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
                        let new_ctrl = r.ctrl_tx_tail.doorbell_seq.load(Ordering::Acquire)
                            != ctrl_doorbell
                            || r.ctrl_tx_tail.val.load(Ordering::Acquire) != ctrl_tx_h;
                        let new_tx = r.tx_tail.doorbell_seq.load(Ordering::Acquire) != tx_doorbell
                            || r.tx_tail.val.load(Ordering::Acquire) != tx_h;
                        if !tx_blocked && (new_ctrl || new_tx) {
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
