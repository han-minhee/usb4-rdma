//! Direct zero-copy `io_uring` worker thread backed by `DirectRings`.
//!
//! Eliminates the double-hop `SharedRings` -> `UringLink` payload copies for `uring`
//! links by registering `rx_slabs` for direct `ReadFixed` ingress, draining express
//! `ctrl_tx_slots` strictly before bulk `tx_slots`, and submitting zero-copy UMA MR
//! subranges via scatter-gather `Writev` (`TxBufferRef` held until the write CQE retires).

use crate::os::wake_fd;
use io_uring::{IoUring, opcode, squeue, types};
use std::{
    fs::File,
    mem::ManuallyDrop,
    os::fd::AsRawFd,
    sync::{Arc, atomic::Ordering, atomic::fence},
    time::{Duration, Instant},
};
use usb4_proto::{Error, Result, framer::Framer};

use super::rings::{
    BULK_WRITEV_FRAMES, DirectRings, RING_CAP, RX_SLAB_COUNT, RxKind, TX_WRITEV_IOVS,
    URING_RX_SLAB_BYTES,
};
use super::worker::{WaitOutcome, WaitSpec, wait_for_work};

mod cq;
mod rx;
mod tx;

const MAX_BULK_IOVS: usize = BULK_WRITEV_FRAMES * 2;
const MAX_TX_IOVS: usize = if MAX_BULK_IOVS > TX_WRITEV_IOVS {
    MAX_BULK_IOVS
} else {
    TX_WRITEV_IOVS
};
// Pre-registered staging buffer for small/control TX batches (64 KiB/link keeps 4 links
// at ~4.44 MiB registered total, well inside an 8 MiB RLIMIT_MEMLOCK).
const TX_FIXED_BYTES: usize = 64 * 1024;
const TX_FIXED_BUF_IDX: u16 = RX_SLAB_COUNT as u16;

#[derive(Clone, Copy)]
enum TxFlight {
    None,
    Ctrl { start_h: usize, count: usize },
    Bulk { start_h: usize, count: usize },
}

pub(super) struct UringWorker {
    ring: Option<IoUring>,
    file: ManuallyDrop<File>,
    rings: ManuallyDrop<Arc<DirectRings>>,
    registered_fd: bool,
    // Heap-pinned iovec array read by the kernel during an active Writev SQE.
    tx_iovs: ManuallyDrop<Box<[libc::iovec; MAX_TX_IOVS]>>,
    // Pre-registered contiguous buffer for WriteFixed on small control/inline TX batches.
    tx_fixed: ManuallyDrop<Box<[u8]>>,
    active: [bool; 4],
    cancel_sent: [bool; 4],
    wait: [bool; 2],
    poll_failed: [bool; 2],
    tx_flight: TxFlight,
    ctrl_encoded_t: usize,
    encoded_t: usize,
    framer: Framer,
    cur_slab: usize,
    rx_t: usize,
    is_tcp: bool,
    quickack: bool,
    eof: bool,
    tx_closed: bool,
    closed_pushed: bool,
    shutdown_done: bool,
}

impl UringWorker {
    pub(super) fn new(
        file: File,
        rings: Arc<DirectRings>,
        sqpoll: bool,
        is_tcp: bool,
    ) -> Result<Self> {
        // Avoid DEFER_TASKRUN so CQEs wake ring_fd immediately inside ppoll.
        let ring = if sqpoll {
            let mut builder = IoUring::builder();
            builder.setup_sqpoll(2000);
            builder.build(64)?
        } else {
            let mut single = IoUring::builder();
            single.setup_single_issuer().setup_r_disabled();
            match single.build(64) {
                Ok(ring) => ring,
                Err(_) => IoUring::builder().build(64)?,
            }
        };
        let mut tx_fixed = vec![0u8; TX_FIXED_BYTES].into_boxed_slice();
        let mut iov = [libc::iovec {
            iov_base: std::ptr::null_mut(),
            iov_len: 0,
        }; RX_SLAB_COUNT + 1];
        for (idx, slot) in iov[..RX_SLAB_COUNT].iter_mut().enumerate() {
            *slot = libc::iovec {
                iov_base: rings.rx_slabs[idx][0].get().cast(),
                iov_len: URING_RX_SLAB_BYTES,
            };
        }
        iov[RX_SLAB_COUNT] = libc::iovec {
            iov_base: tx_fixed.as_mut_ptr().cast(),
            iov_len: TX_FIXED_BYTES,
        };
        // SAFETY: `rings.rx_slabs` and `tx_fixed` are heap-stable until shutdown unregisters
        // them or quarantines them via ManuallyDrop if cancellation times out.
        unsafe { ring.submitter().register_buffers(&iov) }?;
        let registered_fd = ring.submitter().register_files(&[file.as_raw_fd()]).is_ok();
        if !sqpoll {
            // Ignore EINVAL if the fallback builder did not set setup_r_disabled().
            let _ = ring.submitter().register_enable_rings();
        }
        let rx_t = rings.rx_tail.val.load(Ordering::Relaxed);
        let tx_iovs = Box::new(
            [libc::iovec {
                iov_base: std::ptr::null_mut(),
                iov_len: 0,
            }; MAX_TX_IOVS],
        );
        Ok(Self {
            ring: Some(ring),
            file: ManuallyDrop::new(file),
            rings: ManuallyDrop::new(rings),
            registered_fd,
            tx_iovs: ManuallyDrop::new(tx_iovs),
            tx_fixed: ManuallyDrop::new(tx_fixed),
            active: [false; 4],
            cancel_sent: [false; 4],
            wait: [false; 2],
            poll_failed: [false; 2],
            tx_flight: TxFlight::None,
            ctrl_encoded_t: 0,
            encoded_t: 0,
            framer: Framer::default(),
            cur_slab: 0,
            rx_t,
            is_tcp,
            quickack: is_tcp && crate::usb4_ip::quickack_enabled(),
            eof: false,
            tx_closed: false,
            closed_pushed: false,
            shutdown_done: false,
        })
    }

    pub(super) fn submit_retry(ring: &IoUring) -> Result<()> {
        loop {
            match ring.submit() {
                Ok(_) => return Ok(()),
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e.into()),
            }
        }
    }

    pub(super) fn push_sqe(&mut self, entry: squeue::Entry, slot_idx: usize) -> Result<()> {
        let ring = self.ring.as_mut().ok_or(Error::Disconnected)?;
        // SAFETY: caller ensures referenced buffers (`rx_slabs`, `ctrl_tx_slots`, `tx_slots`,
        // `tx_iovs`, and any `TxBufferRef`) stay live and unmodified until the CQE retires.
        unsafe { ring.submission().push(&entry) }.map_err(|_| Error::Exhausted)?;
        self.active[slot_idx] = true;
        Ok(())
    }

    pub(super) fn build_poll_sqe(&self, events: i16, user_data: u64) -> squeue::Entry {
        let entry = if self.registered_fd {
            opcode::PollAdd::new(types::Fixed(0), events as u32)
                .build()
                .user_data(user_data)
        } else {
            opcode::PollAdd::new(types::Fd(self.file.as_raw_fd()), events as u32)
                .build()
                .user_data(user_data)
        };
        entry.flags(squeue::Flags::IO_LINK)
    }

    pub(super) fn build_read_sqe(&self, slab: usize, offset: usize, len: u32) -> squeue::Entry {
        // SAFETY: caller verified `offset <= URING_RX_SLAB_BYTES` and this slab tail is idle.
        let ptr = unsafe { self.rings.rx_slabs[slab][0].get().add(offset) };
        if self.registered_fd {
            opcode::ReadFixed::new(types::Fixed(0), ptr, len, slab as u16)
                .offset(u64::MAX)
                .build()
                .user_data(1)
        } else {
            opcode::ReadFixed::new(types::Fd(self.file.as_raw_fd()), ptr, len, slab as u16)
                .offset(u64::MAX)
                .build()
                .user_data(1)
        }
    }

    pub(super) fn build_write_fixed_sqe(&self, len: u32) -> squeue::Entry {
        let ptr = self.tx_fixed.as_ptr().cast_mut();
        if self.registered_fd {
            opcode::WriteFixed::new(types::Fixed(0), ptr, len, TX_FIXED_BUF_IDX)
                .offset(u64::MAX)
                .build()
                .user_data(2)
        } else {
            opcode::WriteFixed::new(types::Fd(self.file.as_raw_fd()), ptr, len, TX_FIXED_BUF_IDX)
                .offset(u64::MAX)
                .build()
                .user_data(2)
        }
    }

    pub(super) fn build_write_sqe(&self, iov_n: usize) -> squeue::Entry {
        if iov_n == 1 {
            let ptr = self.tx_iovs[0].iov_base.cast::<u8>().cast_const();
            let len = self.tx_iovs[0].iov_len as u32;
            if self.registered_fd {
                opcode::Write::new(types::Fixed(0), ptr, len)
                    .offset(u64::MAX)
                    .build()
                    .user_data(2)
            } else {
                opcode::Write::new(types::Fd(self.file.as_raw_fd()), ptr, len)
                    .offset(u64::MAX)
                    .build()
                    .user_data(2)
            }
        } else if self.registered_fd {
            opcode::Writev::new(types::Fixed(0), self.tx_iovs.as_ptr(), iov_n as u32)
                .offset(u64::MAX)
                .build()
                .user_data(2)
        } else {
            opcode::Writev::new(
                types::Fd(self.file.as_raw_fd()),
                self.tx_iovs.as_ptr(),
                iov_n as u32,
            )
            .offset(u64::MAX)
            .build()
            .user_data(2)
        }
    }

    pub(super) fn run(&mut self, spin_us: u64) -> Result<()> {
        let budget = Duration::from_micros(spin_us);
        let mut active = Instant::now();
        let mut spinning = true;
        let tx_wake = self.rings.tx_wake.read_fd();
        let rx_wake = self.rings.rx_wake.write_fd();
        let ring_fd = self.ring.as_ref().map(AsRawFd::as_raw_fd);
        let mut idle_spins: u32 = 0;
        let mut idle_polls: u32 = 0;

        // Arm initial ReadFixed immediately so incoming frames wake ring_fd without a round trip.
        if self.schedule_rx()? {
            Self::submit_retry(self.ring.as_ref().unwrap())?;
        }

        while !self.rings.stop.load(Ordering::Acquire) {
            let mut progressed = false;
            self.drain_cqes(&mut progressed)?;

            let mut pushed_rx = false;
            if !self.active[0] {
                self.extract_complete(&mut pushed_rx, &mut progressed)?;
            }
            if self.eof && !self.closed_pushed {
                self.rings.closed.store(true, Ordering::Release);
                let rx_h = self.rings.rx_head.val.load(Ordering::Acquire);
                if self.rx_t.wrapping_sub(rx_h) < RING_CAP {
                    let idx = self.rx_t & (RING_CAP - 1);
                    // SAFETY: worker owns `rx_slots[idx]` before advancing `rx_tail`.
                    let slot = unsafe { &mut *self.rings.rx_slots[idx].get() };
                    slot.kind = RxKind::Closed;
                    self.rx_t = self.rx_t.wrapping_add(1);
                    pushed_rx = true;
                    self.closed_pushed = true;
                    progressed = true;
                }
            }
            if pushed_rx {
                self.rings.rx_tail.val.store(self.rx_t, Ordering::Release);
                fence(Ordering::SeqCst);
                if self.rings.service_sleeping.load(Ordering::Relaxed) {
                    wake_fd(rx_wake);
                }
            }

            let mut pushed_sqe = false;
            if self.schedule_tx()? {
                pushed_sqe = true;
                progressed = true;
            }
            if !self.active[0] && !self.active[2] && self.schedule_rx()? {
                pushed_sqe = true;
            }
            if pushed_sqe {
                Self::submit_retry(self.ring.as_ref().unwrap())?;
            }

            if self.eof
                && self.closed_pushed
                && (self.tx_closed
                    || (self.rings.ctrl_tx_head.val.load(Ordering::Relaxed)
                        == self.rings.ctrl_tx_tail.val.load(Ordering::Acquire)
                        && self.rings.tx_head.val.load(Ordering::Relaxed)
                            == self.rings.tx_tail.val.load(Ordering::Acquire)))
            {
                break;
            }

            if progressed {
                idle_spins = 0;
                idle_polls = 0;
                spinning = true;
                active = Instant::now();
                continue;
            }
            if spinning {
                idle_spins = idle_spins.wrapping_add(1);
                if (idle_spins & 31) != 0 || active.elapsed() < budget {
                    // Checking io_uring CQ head/tail is a pure userspace atomic load, so avoid
                    // multi-pause backoff that adds RTT jitter on waiting receives.
                    std::hint::spin_loop();
                    continue;
                }
                spinning = false;
                idle_spins = 0;
            }

            let tx_blocked = self.active[1] || self.active[3];
            match wait_for_work(WaitSpec {
                tx_wake,
                link_fd: ring_fd,
                // io_uring signals both TX and RX CQEs via POLLIN on ring_fd; POLLOUT would spin.
                want_rx: true,
                want_tx: false,
                tx_blocked,
                worker_sleeping: &self.rings.worker_sleeping,
                tx_head: &self.rings.tx_head,
                tx_tail: &self.rings.tx_tail,
                ctrl_tx_head: Some(&self.rings.ctrl_tx_head),
                ctrl_tx_tail: Some(&self.rings.ctrl_tx_tail),
                stop: &self.rings.stop,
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

    fn shutdown_in_place(&mut self) {
        if self.shutdown_done {
            return;
        }
        self.shutdown_done = true;
        if let Some(ring) = self.ring.as_mut() {
            let mut pushed_cancel = false;
            for index in 0..4 {
                if self.active[index] && !self.cancel_sent[index] {
                    let entry = opcode::AsyncCancel::new(index as u64 + 1)
                        .build()
                        .user_data(16 + index as u64);
                    // SAFETY: cancellation targets opaque user-data IDs of our own active SQEs.
                    if unsafe { ring.submission().push(&entry) }.is_ok() {
                        self.cancel_sent[index] = true;
                        pushed_cancel = true;
                    }
                }
            }
            if pushed_cancel {
                let _ = Self::submit_retry(ring);
            }
            let start = Instant::now();
            while self.active.iter().any(|&v| v) {
                let mut dummy = false;
                let _ = self.drain_cqes(&mut dummy);
                if start.elapsed() > Duration::from_secs(1) {
                    // Kernel ownership is uncertain; quarantine ring and leave ManuallyDrop
                    // buffers (`tx_fixed`, `tx_iovs`, `file`, `rings`) leaked to prevent UAF.
                    std::mem::forget(self.ring.take());
                    return;
                }
                std::thread::yield_now();
            }
        }
        if let Some(ring) = self.ring.take() {
            if self.registered_fd {
                let _ = ring.submitter().unregister_files();
            }
            let _ = ring.submitter().unregister_buffers();
        }
        // SAFETY: all SQEs have retired and buffers/FD are unregistered; this runs at most once
        // because `self.shutdown_done` is checked and set above.
        unsafe {
            ManuallyDrop::drop(&mut self.tx_fixed);
            ManuallyDrop::drop(&mut self.tx_iovs);
            ManuallyDrop::drop(&mut self.file);
            ManuallyDrop::drop(&mut self.rings);
        }
    }

    pub(super) fn shutdown(mut self) {
        self.shutdown_in_place();
    }
}

impl Drop for UringWorker {
    fn drop(&mut self) {
        self.shutdown_in_place();
    }
}
