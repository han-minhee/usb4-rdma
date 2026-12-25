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
use usb4_proto::{
    Error, Result,
    framer::Framer,
    protocol::{HEADER, MAX_FRAME, Packet},
};

use super::rings::{
    BULK_WRITEV_FRAMES, CTRL_RING_CAP, DirectRings, RING_CAP, RX_SLAB_COUNT, RxKind, TX_RING_CAP,
    TX_WRITEV_IOVS, URING_RX_SLAB_BYTES,
};
use super::worker::{WaitOutcome, WaitSpec, wait_for_work};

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

    fn submit_retry(ring: &IoUring) -> Result<()> {
        loop {
            match ring.submit() {
                Ok(_) => return Ok(()),
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e.into()),
            }
        }
    }

    fn push_sqe(&mut self, entry: squeue::Entry, slot_idx: usize) -> Result<()> {
        let ring = self.ring.as_mut().ok_or(Error::Disconnected)?;
        // SAFETY: caller ensures referenced buffers (`rx_slabs`, `ctrl_tx_slots`, `tx_slots`,
        // `tx_iovs`, and any `TxBufferRef`) stay live and unmodified until the CQE retires.
        unsafe { ring.submission().push(&entry) }.map_err(|_| Error::Exhausted)?;
        self.active[slot_idx] = true;
        Ok(())
    }

    fn build_poll_sqe(&self, events: i16, user_data: u64) -> squeue::Entry {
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

    fn build_read_sqe(&self, slab: usize, offset: usize, len: u32) -> squeue::Entry {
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

    fn build_write_fixed_sqe(&self, len: u32) -> squeue::Entry {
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

    fn build_write_sqe(&self, iov_n: usize) -> squeue::Entry {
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

    fn extract_complete(&mut self, pushed_rx: &mut bool, progressed: &mut bool) -> Result<()> {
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

    fn drain_cqes(&mut self, progressed: &mut bool) -> Result<()> {
        let mut completions = [(0u64, 0i32); 32];
        let mut n = 0usize;
        {
            let ring = self.ring.as_mut().ok_or(Error::Disconnected)?;
            for c in ring.completion() {
                completions[n] = (c.user_data(), c.result());
                n += 1;
                if n == 32 {
                    break;
                }
            }
        }
        if n > 0 {
            *progressed = true;
        }
        let mut first_error = None;
        let mut completed_bulk_bytes: u64 = 0;
        let rx_wake = self.rings.rx_wake.write_fd();

        for &(id, result) in &completions[..n] {
            if !(1..=4).contains(&id) {
                continue;
            }
            self.active[id as usize - 1] = false;
            if result == -libc::ECANCELED {
                if id == 2 {
                    self.tx_flight = TxFlight::None;
                } else if id == 1 && self.poll_failed[0] {
                    self.poll_failed[0] = false;
                }
                continue;
            }
            if result == -libc::EINTR {
                if id == 2 {
                    self.tx_flight = TxFlight::None;
                }
                continue;
            }
            if result < 0 {
                if id == 2 {
                    self.tx_flight = TxFlight::None;
                }
                if result == -libc::EAGAIN && (id == 1 || id == 2) {
                    self.wait[id as usize - 1] = true;
                    continue;
                }
                if id == 2 && self.eof && matches!(-result, libc::EPIPE | libc::ECONNRESET) {
                    self.tx_closed = true;
                    continue;
                }
                if id == 3 || id == 4 {
                    self.poll_failed[id as usize - 3] = true;
                }
                first_error
                    .get_or_insert_with(|| std::io::Error::from_raw_os_error(-result).into());
                continue;
            }
            match id {
                1 => {
                    self.wait[0] = false;
                    if result == 0 {
                        self.eof = true;
                        if !self.framer.is_empty() {
                            first_error.get_or_insert(Error::Protocol("EOF inside stream frame"));
                        }
                        continue;
                    }
                    if let Err(err) = self.framer.filled(result as usize, URING_RX_SLAB_BYTES) {
                        first_error.get_or_insert(err);
                    } else if self.is_tcp && self.quickack && result < 4096 {
                        crate::usb4_ip::rearm_quickack(self.file.as_raw_fd());
                    }
                }
                2 => {
                    self.wait[1] = false;
                    let flight = std::mem::replace(&mut self.tx_flight, TxFlight::None);
                    if result == 0 {
                        first_error.get_or_insert(Error::Disconnected);
                        continue;
                    }
                    let mut rem_written = result as usize;
                    match flight {
                        TxFlight::None => {}
                        TxFlight::Ctrl { mut start_h, count } => {
                            let end_h = start_h.wrapping_add(count);
                            while rem_written > 0 && start_h != end_h {
                                let idx = start_h & (CTRL_RING_CAP - 1);
                                // SAFETY: worker exclusively updates `slot.written` until advancing `ctrl_tx_head`.
                                let slot = unsafe { &mut *self.rings.ctrl_tx_slots[idx].get() };
                                let total = slot.wire_len;
                                let need = total - slot.written;
                                if rem_written >= need {
                                    rem_written -= need;
                                    completed_bulk_bytes += total as u64;
                                    slot.written = 0;
                                    start_h = start_h.wrapping_add(1);
                                } else {
                                    slot.written += rem_written;
                                    rem_written = 0;
                                }
                            }
                            if start_h != self.rings.ctrl_tx_head.val.load(Ordering::Relaxed) {
                                self.rings
                                    .ctrl_tx_head
                                    .val
                                    .store(start_h, Ordering::Release);
                            }
                        }
                        TxFlight::Bulk { mut start_h, count } => {
                            let end_h = start_h.wrapping_add(count);
                            while rem_written > 0 && start_h != end_h {
                                let idx = start_h & (TX_RING_CAP - 1);
                                // SAFETY: worker exclusively updates `slot.written` and drops `ext`
                                // after the write CQE completes, before advancing `tx_head`.
                                let slot = unsafe { &mut *self.rings.tx_slots[idx].get() };
                                let total = slot.wire_len;
                                let need = total - slot.written;
                                if rem_written >= need {
                                    rem_written -= need;
                                    slot.ext = None;
                                    slot.written = 0;
                                    completed_bulk_bytes += total as u64;
                                    start_h = start_h.wrapping_add(1);
                                } else {
                                    slot.written += rem_written;
                                    rem_written = 0;
                                }
                            }
                            if start_h != self.rings.tx_head.val.load(Ordering::Relaxed) {
                                self.rings.tx_head.val.store(start_h, Ordering::Release);
                            }
                        }
                    }
                }
                3 | 4 => {
                    let slot = id as usize - 3;
                    self.wait[slot] = false;
                    let fatal = result & (libc::POLLERR | libc::POLLNVAL) as i32 != 0;
                    let hup = if result & libc::POLLHUP as i32 != 0 {
                        if result & libc::POLLIN as i32 == 0 {
                            true
                        } else {
                            let mut avail: libc::c_int = 0;
                            // SAFETY: live owned fd and initialized out-pointer.
                            let rc = unsafe {
                                libc::ioctl(self.file.as_raw_fd(), libc::FIONREAD, &mut avail)
                            };
                            !(rc == 0 && avail > 0)
                        }
                    } else {
                        false
                    };
                    if fatal || hup {
                        self.poll_failed[slot] = true;
                        first_error.get_or_insert_with(|| {
                            std::io::Error::from_raw_os_error(libc::EPIPE).into()
                        });
                    }
                }
                _ => {}
            }
        }
        if completed_bulk_bytes > 0 {
            self.rings
                .tx_completed_bytes
                .fetch_add(completed_bulk_bytes, Ordering::Release);
            fence(Ordering::SeqCst);
            if self.rings.service_sleeping.load(Ordering::Relaxed) {
                wake_fd(rx_wake);
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    fn schedule_tx(&mut self) -> Result<bool> {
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

    fn schedule_rx(&mut self) -> Result<bool> {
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
