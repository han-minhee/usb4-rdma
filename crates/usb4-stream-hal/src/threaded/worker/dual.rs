use super::super::*;
use super::io::{
    RxTarget, drain_bulk_tx, drain_ctrl_tx, drain_rx_slabs, publish_tx_completion, published_index,
};
use super::wait::{DualWaitSpec, WaitOutcome, wait_for_dual_tcp_work};
use crate::os::wake_fd;
use std::{
    os::fd::AsRawFd,
    sync::atomic::{Ordering, fence},
    time::{Duration, Instant},
};
use usb4_proto::{Result, framer::Framer, protocol::MAX_FRAME};

/// Zero-extra-thread dual-socket TCP worker: express `ctrl_tx_slots` and `ctrl_fd` RX run on
/// a dedicated TCP socket independent of bulk `SO_SNDBUF` backpressure or partial bulk writes.
pub(in crate::threaded) fn dual_tcp_worker_loop(
    bulk_file: &std::fs::File,
    ctrl_file: &std::fs::File,
    r: &DirectRings,
    completions: &SlotEpochTracker,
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
        let (ctrl_tx_t, ctrl_doorbell) = published_index(&r.ctrl_tx_tail);
        let mut tx_h = r.tx_head.val.load(Ordering::Relaxed);
        let (tx_t, bulk_doorbell) = published_index(&r.tx_tail);
        let mut ctrl_tx_blocked = false;
        let mut bulk_tx_blocked = false;
        let mut completed_bytes: u64 = 0;

        // 1. Drain express control TX unconditionally on ctrl_fd (never blocked by bulk_fd).
        drain_ctrl_tx(
            ctrl_fd,
            true,
            r,
            &mut ctrl_tx_h,
            ctrl_tx_t,
            &mut ctrl_encoded_t,
            eof,
            &mut ctrl_tx_closed,
            &mut ctrl_tx_blocked,
            &mut completed_bytes,
            &mut progressed,
        )?;

        // 2. Issue one bounded bulk writev/sendmsg on bulk_fd (zero-copy TxBufferRef preserved).
        if !bulk_tx_closed && !bulk_tx_blocked && tx_h != tx_t {
            let bulk_mid = {
                let idx = tx_h & (TX_RING_CAP - 1);
                // SAFETY: Worker exclusively updates slot.written until advancing tx_head.
                unsafe { (*r.tx_slots[idx].get()).written > 0 }
            };
            drain_bulk_tx(
                bulk_fd,
                true,
                r,
                &mut tx_h,
                tx_t,
                &mut encoded_t,
                bulk_mid,
                eof,
                &mut bulk_tx_closed,
                &mut bulk_tx_blocked,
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
                    let new_ctrl = r.ctrl_tx_tail.doorbell_seq.load(Ordering::Acquire)
                        != ctrl_doorbell
                        || r.ctrl_tx_tail.val.load(Ordering::Acquire) != ctrl_tx_h;
                    let new_bulk = r.tx_tail.doorbell_seq.load(Ordering::Acquire) != bulk_doorbell
                        || r.tx_tail.val.load(Ordering::Acquire) != tx_h;
                    if (!ctrl_tx_blocked && new_ctrl) || (!bulk_tx_blocked && new_bulk) {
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
