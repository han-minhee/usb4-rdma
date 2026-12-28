//! Registered-buffer `io_uring` adapter with ping-pong TX/RX halves and linked poll->read.
use crate::{Event, FastPoll, LinkCapabilities, StreamTransport};
use io_uring::{IoUring, opcode, squeue, types};
use std::{
    collections::VecDeque,
    fs::File,
    ops::Range,
    os::fd::{AsRawFd, RawFd},
    ptr::NonNull,
    sync::Arc,
    time::{Duration, Instant},
};
use usb4_proto::{
    Error, Result,
    framer::Framer,
    protocol::{FrameHeader, MAX_FRAME, Packet, PacketPool},
};

const TX_HALF_CAP: usize = 8;
const TX_TOTAL_CAP: usize = TX_HALF_CAP * 2;
const RX_HALF_CAP: usize = 4;

// The pointer is stable and the allocation is never borrowed as a whole while the
// kernel owns a range. Only the ring owner accesses the data; extra Arcs are leases.
struct RegisteredBuffer {
    pointer: NonNull<u8>,
    size: usize,
}

// SAFETY: the allocation may move between threads with its single reactor owner.
unsafe impl Send for RegisteredBuffer {}
// SAFETY: all byte access is unsafe and serialized by the reactor and its CQE state.
unsafe impl Sync for RegisteredBuffer {}

impl RegisteredBuffer {
    fn new(size: usize) -> Arc<Self> {
        let raw = Box::into_raw(vec![0u8; size].into_boxed_slice()).cast::<u8>();
        let pointer = NonNull::new(raw).expect("non-null allocation");
        Arc::new(Self { pointer, size })
    }

    unsafe fn bytes(&self) -> &[u8] {
        // SAFETY: the caller excludes concurrent writers for the entire borrow.
        unsafe { std::slice::from_raw_parts(self.pointer.as_ptr(), self.size) }
    }

    unsafe fn mutate<T>(&self, range: Range<usize>, f: impl FnOnce(&mut [u8]) -> T) -> T {
        assert!(range.end <= self.size);
        // SAFETY: the caller excludes conflicting access to this initialized range.
        let bytes = unsafe {
            std::slice::from_raw_parts_mut(self.pointer.as_ptr().add(range.start), range.len())
        };
        f(bytes)
    }
}

impl Drop for RegisteredBuffer {
    fn drop(&mut self) {
        // SAFETY: `self.pointer` and `self.size` come from `Box::into_raw(Box<[u8]>)` in `new`.
        unsafe {
            let slice = std::ptr::slice_from_raw_parts_mut(self.pointer.as_ptr(), self.size);
            drop(Box::from_raw(slice));
        }
    }
}

pub struct UringLink {
    pool: PacketPool,
    ring: Option<IoUring>,
    rings_enabled: bool,
    file: File,
    registered_fd: bool,
    // Ping-pong registered TX buffers (indices 0, 1) and one RX buffer (index 2).
    tx: [Option<Arc<RegisteredBuffer>>; 2],
    rx: Option<Arc<RegisteredBuffer>>,
    caps: LinkCapabilities,
    tx_fill: usize,
    tx_flight: Option<usize>,
    tx_len: [usize; 2],
    tx_pos: [usize; 2],
    framer: Framer,
    active: [bool; 4],
    cancel_sent: [bool; 4],
    leases: [Option<Arc<RegisteredBuffer>>; 2],
    wait: [bool; 2],
    poll_failed: [bool; 2],
    next: u64,
    head_written: usize,
    pending: VecDeque<(u64, usize)>,
    completed: VecDeque<(u64, usize)>,
    closing: bool,
    closed: bool,
    closed_emitted: bool,
    shutdown_attempted: bool,
}

impl UringLink {
    pub fn with_receive_capacity(mut self, capacity: usize) -> Self {
        self.pool = PacketPool::new(capacity);
        self
    }

    pub fn open(path: &std::path::Path, caps: LinkCapabilities, sqpoll: bool) -> Result<Self> {
        use std::os::unix::fs::OpenOptionsExt;
        let f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(libc::O_NONBLOCK | libc::O_CLOEXEC)
            .open(path)?;
        crate::claim_device(&f)?;
        Self::from_file(f, caps, sqpoll)
    }

    pub fn from_file(file: File, mut caps: LinkCapabilities, sqpoll: bool) -> Result<Self> {
        // SAFETY: FD remains owned; fcntl updates its file-status flags.
        let flags = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GETFL) };
        if flags < 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        // SAFETY: live FD and validated existing flags.
        if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        let (ring, rings_enabled) = if sqpoll {
            let mut builder = IoUring::builder();
            builder.setup_sqpoll(2000);
            (builder.build(64)?, true)
        } else {
            // Avoid DEFER_TASKRUN so CQEs wake ring_fd immediately inside ppoll/poll.
            let mut single = IoUring::builder();
            single.setup_single_issuer().setup_r_disabled();
            match single.build(64) {
                Ok(ring) => (ring, false),
                Err(_) => (IoUring::builder().build(64)?, true),
            }
        };
        let tx0 = RegisteredBuffer::new(MAX_FRAME * TX_HALF_CAP);
        let tx1 = RegisteredBuffer::new(MAX_FRAME * TX_HALF_CAP);
        let rx0 = RegisteredBuffer::new(MAX_FRAME * RX_HALF_CAP);
        let registered_fd = if rings_enabled {
            let iov = [
                libc::iovec {
                    iov_base: tx0.pointer.as_ptr().cast(),
                    iov_len: tx0.size,
                },
                libc::iovec {
                    iov_base: tx1.pointer.as_ptr().cast(),
                    iov_len: tx1.size,
                },
                libc::iovec {
                    iov_base: rx0.pointer.as_ptr().cast(),
                    iov_len: rx0.size,
                },
            ];
            // SAFETY: boxed allocations are stable and retained until every I/O is
            // canceled/drained; quarantine in Drop preserves them on shutdown failure.
            unsafe { ring.submitter().register_buffers(&iov) }?;
            ring.submitter().register_files(&[file.as_raw_fd()]).is_ok()
        } else {
            false
        };
        caps.fixed_buffers = true;
        caps.sqpoll = sqpoll;
        Ok(Self {
            pool: PacketPool::new(64),
            ring: Some(ring),
            rings_enabled,
            file,
            registered_fd,
            tx: [Some(tx0), Some(tx1)],
            rx: Some(rx0),
            caps,
            tx_fill: 0,
            tx_flight: None,
            tx_len: [0, 0],
            tx_pos: [0, 0],
            framer: Framer::default(),
            active: [false; 4],
            cancel_sent: [false; 4],
            leases: [None, None],
            wait: [false; 2],
            poll_failed: [false; 2],
            next: 1,
            head_written: 0,
            pending: VecDeque::with_capacity(TX_TOTAL_CAP),
            completed: VecDeque::with_capacity(TX_TOTAL_CAP),
            closing: false,
            closed: false,
            closed_emitted: false,
            shutdown_attempted: false,
        })
    }

    fn ensure_enabled(&mut self) -> Result<()> {
        if self.rings_enabled {
            return Ok(());
        }
        let ring = self.ring.as_ref().ok_or(Error::Disconnected)?;
        let tx0 = self.tx[0].as_ref().ok_or(Error::Disconnected)?;
        let tx1 = self.tx[1].as_ref().ok_or(Error::Disconnected)?;
        let rx0 = self.rx.as_ref().ok_or(Error::Disconnected)?;
        let iov = [
            libc::iovec {
                iov_base: tx0.pointer.as_ptr().cast(),
                iov_len: tx0.size,
            },
            libc::iovec {
                iov_base: tx1.pointer.as_ptr().cast(),
                iov_len: tx1.size,
            },
            libc::iovec {
                iov_base: rx0.pointer.as_ptr().cast(),
                iov_len: rx0.size,
            },
        ];
        // SAFETY: allocations remain live and pinned until unregistered or quarantined in Drop.
        unsafe { ring.submitter().register_buffers(&iov) }?;
        self.registered_fd = ring
            .submitter()
            .register_files(&[self.file.as_raw_fd()])
            .is_ok();
        ring.submitter().register_enable_rings()?;
        self.rings_enabled = true;
        Ok(())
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

    fn has_tx_space(&mut self, needed: usize) -> bool {
        if self.closing || self.closed || self.pending.len() + self.completed.len() >= TX_TOTAL_CAP
        {
            return false;
        }
        let idx = self.tx_fill;
        if self.tx_flight == Some(idx) {
            return false;
        }
        let tx = self.tx[idx].as_ref().unwrap();
        if self.tx_len[idx] + needed <= tx.size {
            return true;
        }
        if self.tx_pos[idx] > 0 {
            let pos = self.tx_pos[idx];
            let len = self.tx_len[idx];
            // SAFETY: tx_flight != Some(idx), so the reactor exclusively owns this TX half.
            unsafe { tx.mutate(0..tx.size, |bytes| bytes.copy_within(pos..len, 0)) };
            self.tx_len[idx] -= pos;
            self.tx_pos[idx] = 0;
        }
        self.tx_len[idx] + needed <= tx.size
    }

    fn push(
        &mut self,
        entry: squeue::Entry,
        index: usize,
        lease: Option<Arc<RegisteredBuffer>>,
    ) -> Result<()> {
        let ring = self.ring.as_mut().ok_or(Error::Disconnected)?;
        // SAFETY: entry pointers reference registered, stable buffers. Single owner
        // serializes the SQ and never reuses an active read/write buffer half.
        unsafe { ring.submission().push(&entry) }.map_err(|_| Error::Exhausted)?;
        self.active[index] = true;
        if index < 2 {
            self.leases[index] = lease;
        }
        Ok(())
    }

    fn build_read_sqe(&self, offset: usize, len: u32) -> squeue::Entry {
        let rx = self.rx.as_ref().unwrap();
        // SAFETY: caller guarantees `offset <= rx.size` and the RX buffer is idle.
        let ptr = unsafe { rx.pointer.as_ptr().add(offset) };
        if self.registered_fd {
            opcode::ReadFixed::new(types::Fixed(0), ptr, len, 2)
                .offset(u64::MAX)
                .build()
                .user_data(1)
        } else {
            opcode::ReadFixed::new(types::Fd(self.file.as_raw_fd()), ptr, len, 2)
                .offset(u64::MAX)
                .build()
                .user_data(1)
        }
    }

    fn build_write_sqe(&self, buf_idx: usize) -> squeue::Entry {
        let tx = self.tx[buf_idx].as_ref().unwrap();
        // SAFETY: caller guarantees `tx_pos[buf_idx] < tx_len[buf_idx] <= tx.size`.
        let ptr = unsafe { tx.pointer.as_ptr().add(self.tx_pos[buf_idx]) };
        let len = (self.tx_len[buf_idx] - self.tx_pos[buf_idx]) as u32;
        if self.registered_fd {
            opcode::WriteFixed::new(types::Fixed(0), ptr, len, buf_idx as u16)
                .offset(u64::MAX)
                .build()
                .user_data(2)
        } else {
            opcode::WriteFixed::new(types::Fd(self.file.as_raw_fd()), ptr, len, buf_idx as u16)
                .offset(u64::MAX)
                .build()
                .user_data(2)
        }
    }

    fn build_poll_sqe(&self, events: i16, user_data: u64, link_next: bool) -> squeue::Entry {
        let mut entry = if self.registered_fd {
            opcode::PollAdd::new(types::Fixed(0), events as u32)
                .build()
                .user_data(user_data)
        } else {
            opcode::PollAdd::new(types::Fd(self.file.as_raw_fd()), events as u32)
                .build()
                .user_data(user_data)
        };
        if link_next {
            entry = entry.flags(squeue::Flags::IO_LINK);
        }
        entry
    }

    fn next_tx_to_submit(&self) -> Option<usize> {
        if self.tx_flight.is_some() {
            return None;
        }
        let first = self.tx_fill ^ 1;
        if self.tx_pos[first] < self.tx_len[first] {
            Some(first)
        } else if self.tx_pos[self.tx_fill] < self.tx_len[self.tx_fill] {
            Some(self.tx_fill)
        } else {
            None
        }
    }

    fn schedule(&mut self, allow_rx: bool) -> Result<()> {
        if self.closing || self.closed {
            return Ok(());
        }
        let mut pushed = false;
        if allow_rx && !self.active[0] && !self.active[2] {
            let rx = self.rx.as_ref().unwrap();
            // SAFETY: no active ReadFixed on `rx` and no borrowed frames live across `schedule()`.
            unsafe { rx.mutate(0..rx.size, |bytes| self.framer.compact(bytes)) };
            let end = self.framer.end();
            let capacity = rx.size;
            if capacity > end {
                let len = (capacity - end) as u32;
                let lease = self.rx.clone();
                if self.wait[0] {
                    self.poll_failed[0] = false;
                    let poll_entry = self.build_poll_sqe(libc::POLLIN, 3, true);
                    let read_entry = self.build_read_sqe(end, len);
                    self.push(poll_entry, 2, None)?;
                    self.push(read_entry, 0, lease)?;
                } else {
                    let read_entry = self.build_read_sqe(end, len);
                    self.push(read_entry, 0, lease)?;
                }
                pushed = true;
            }
        }
        if !self.active[1]
            && !self.active[3]
            && let Some(tx_idx) = self.next_tx_to_submit()
        {
            let lease = self.tx[tx_idx].clone();
            self.tx_flight = Some(tx_idx);
            if self.tx_fill == tx_idx {
                self.tx_fill ^= 1;
            }
            if self.wait[1] {
                self.poll_failed[1] = false;
                let poll_entry = self.build_poll_sqe(libc::POLLOUT, 4, true);
                let write_entry = self.build_write_sqe(tx_idx);
                self.push(poll_entry, 3, None)?;
                self.push(write_entry, 1, lease)?;
            } else {
                let write_entry = self.build_write_sqe(tx_idx);
                self.push(write_entry, 1, lease)?;
            }
            pushed = true;
        }
        if pushed {
            Self::submit_retry(self.ring.as_ref().unwrap())?;
        }
        Ok(())
    }

    fn drain(&mut self) -> Result<bool> {
        let mut completions = [(0u64, 0i32); 32];
        let mut n = 0;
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
        let mut first_error = None;
        for &(id, result) in &completions[..n] {
            if !(1..=4).contains(&id) {
                continue;
            }
            self.active[id as usize - 1] = false;
            if id <= 2 {
                self.leases[id as usize - 1].take();
            }
            if result == -libc::ECANCELED {
                if self.closing {
                    continue;
                }
                if id <= 2 && self.poll_failed[id as usize - 1] {
                    self.poll_failed[id as usize - 1] = false;
                    if id == 2 {
                        self.tx_flight = None;
                    }
                    continue;
                }
            }
            if result == -libc::EINTR {
                if id == 2 {
                    self.tx_flight = None;
                }
                continue;
            }
            if result < 0 {
                if id == 2 {
                    self.tx_flight = None;
                }
                if result == -libc::EAGAIN && (id == 1 || id == 2) {
                    self.wait[id as usize - 1] = true;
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
                        self.closed = true;
                        continue;
                    }
                    let rx_size = self.rx.as_ref().unwrap().size;
                    if let Err(error) = self.framer.filled(result as usize, rx_size) {
                        first_error.get_or_insert(error);
                    }
                }
                2 => {
                    self.wait[1] = false;
                    let idx = self.tx_flight.take().unwrap_or(self.tx_fill ^ 1);
                    if result == 0 {
                        first_error.get_or_insert(Error::Disconnected);
                        continue;
                    }
                    let written = result as usize;
                    self.tx_pos[idx] += written;
                    self.head_written += written;
                    while let Some(&(pid, pbytes)) = self.pending.front() {
                        if self.head_written < pbytes {
                            break;
                        }
                        self.head_written -= pbytes;
                        self.pending.pop_front();
                        self.completed.push_back((pid, pbytes));
                    }
                    if self.tx_pos[idx] == self.tx_len[idx] {
                        self.tx_pos[idx] = 0;
                        self.tx_len[idx] = 0;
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
                            // SAFETY: self.file is a live owned fd and avail is a valid initialized c_int out-pointer.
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
        first_error.map_or(Ok(n > 0), Err)
    }
}

impl StreamTransport for UringLink {
    fn capabilities(&self) -> LinkCapabilities {
        self.caps
    }

    fn raw_fd(&self) -> Option<RawFd> {
        self.ring.as_ref().map(AsRawFd::as_raw_fd)
    }

    fn has_pending_tx(&self) -> bool {
        // io_uring signals both TX and RX completions via POLLIN on ring_fd; POLLOUT would spin.
        false
    }

    fn has_pending_rx(&self) -> bool {
        !self.completed.is_empty() || !self.framer.is_empty()
    }

    fn drain_tx_completions(&mut self) -> u64 {
        if !self.closed {
            let _ = self.drain();
        }
        let mut total = 0u64;
        while let Some((_, bytes)) = self.completed.pop_front() {
            total += bytes as u64;
        }
        total
    }

    fn spins_in_userspace(&self) -> bool {
        true
    }

    fn can_submit_direct(&self) -> bool {
        !self.closing
            && !self.closed
            && self.tx_flight != Some(self.tx_fill)
            && self.pending.len() + self.completed.len() < TX_TOTAL_CAP
    }

    fn can_submit_data(&self) -> bool {
        self.can_submit_direct()
            && self.pending.len() + self.completed.len()
                < TX_TOTAL_CAP
                    .saturating_sub((TX_TOTAL_CAP / 8).max(1))
                    .max(1)
    }

    fn try_submit(&mut self, p: &Packet) -> Result<Option<u64>> {
        if self.closing || self.closed {
            return Err(Error::Disconnected);
        }
        p.header.validate()?;
        if p.header.length as usize != p.data().len() {
            return Err(Error::Protocol("payload length changed"));
        }
        let needed = p.header.wire_len();
        if (p.header.kind.is_data_plane() && !self.can_submit_data()) || !self.has_tx_space(needed)
        {
            return Ok(None);
        }
        let id = self.next;
        self.next = id.checked_add(1).ok_or(Error::Exhausted)?;
        let idx = self.tx_fill;
        let tx = self.tx[idx].as_ref().unwrap();
        let start = self.tx_len[idx];
        // SAFETY: `tx_flight != Some(idx)` guarantees exclusive ownership of this TX half.
        let n = unsafe { tx.mutate(start..start + needed, |bytes| p.encode(bytes)) }?;
        self.tx_len[idx] += n;
        self.pending.push_back((id, n));
        Ok(Some(id))
    }

    fn try_submit_with(
        &mut self,
        header: &FrameHeader,
        fill: &mut dyn FnMut(&mut [u8]) -> Result<()>,
    ) -> Result<Option<u64>> {
        if self.closing || self.closed {
            return Err(Error::Disconnected);
        }
        header.validate()?;
        let needed = header.wire_len();
        if (header.kind.is_data_plane() && !self.can_submit_data()) || !self.has_tx_space(needed) {
            return Ok(None);
        }
        let id = self.next;
        self.next = id.checked_add(1).ok_or(Error::Exhausted)?;
        let idx = self.tx_fill;
        let tx = self.tx[idx].as_ref().unwrap();
        let start = self.tx_len[idx];
        // SAFETY: `tx_flight != Some(idx)` guarantees exclusive ownership of this TX half.
        let n = unsafe {
            tx.mutate(start..start + needed, |bytes| {
                Packet::encode_with(header, bytes, fill)
            })
        }?;
        self.tx_len[idx] += n;
        self.pending.push_back((id, n));
        Ok(Some(id))
    }

    fn poll(&mut self) -> Result<Option<Event>> {
        match self.poll_fast(&mut |_, _| Ok(false))? {
            FastPoll::Event(event) => Ok(Some(event)),
            FastPoll::Delivered | FastPoll::None => Ok(None),
        }
    }

    fn poll_fast(
        &mut self,
        on_rx: &mut dyn FnMut(FrameHeader, &[u8]) -> Result<bool>,
    ) -> Result<FastPoll> {
        let mut delivered = false;
        let mut event = None;
        let _ = self.poll_fast_batch(
            1,
            &mut |h, payload| {
                let ok = on_rx(h, payload)?;
                if ok {
                    delivered = true;
                }
                Ok(ok)
            },
            &mut |ev| {
                event = Some(ev);
                Ok(())
            },
        )?;
        Ok(if let Some(ev) = event {
            FastPoll::Event(ev)
        } else if delivered {
            FastPoll::Delivered
        } else {
            FastPoll::None
        })
    }

    fn poll_fast_batch(
        &mut self,
        max: usize,
        on_rx: &mut dyn FnMut(FrameHeader, &[u8]) -> Result<bool>,
        on_event: &mut dyn FnMut(Event) -> Result<()>,
    ) -> Result<usize> {
        self.ensure_enabled()?;
        self.drain()?;
        let mut count = 0usize;
        while count < max && self.completed.len() >= TX_TOTAL_CAP {
            let Some((id, bytes)) = self.completed.pop_front() else {
                break;
            };
            on_event(Event::Sent(id, bytes))?;
            count += 1;
        }
        let mut rx_drained = false;
        while count < max && !self.active[0] {
            // SAFETY: the original read CQE retired before this borrow, and scheduling is deferred.
            let bytes = unsafe { self.rx.as_ref().unwrap().bytes() };
            let Some((header, payload)) = self.framer.frame(bytes)? else {
                rx_drained = true;
                break;
            };
            if on_rx(header, payload)? {
                self.framer.consume();
                count += 1;
            } else {
                let packet = self.pool.packet(header, payload)?;
                self.framer.consume();
                on_event(Event::Received(packet))?;
                count += 1;
            }
        }
        if !self.active[0] && !self.active[2] && self.framer.is_empty() {
            rx_drained = true;
        }
        while count < max {
            let Some((id, bytes)) = self.completed.pop_front() else {
                break;
            };
            on_event(Event::Sent(id, bytes))?;
            count += 1;
        }
        if count < max && self.closed {
            if !self.framer.is_empty() {
                return Err(Error::Protocol("EOF inside stream frame"));
            }
            if !self.closed_emitted {
                self.closed_emitted = true;
                on_event(Event::Closed)?;
                count += 1;
            }
            return Ok(count);
        }
        self.schedule(rx_drained)?;
        Ok(count)
    }

    fn flush(&mut self) -> Result<()> {
        if self.closing || self.closed {
            return Ok(());
        }
        self.ensure_enabled()?;
        if !self.active[1]
            && !self.active[3]
            && let Some(tx_idx) = self.next_tx_to_submit()
        {
            let lease = self.tx[tx_idx].clone();
            self.tx_flight = Some(tx_idx);
            if self.tx_fill == tx_idx {
                self.tx_fill ^= 1;
            }
            if self.wait[1] {
                self.poll_failed[1] = false;
                let poll_entry = self.build_poll_sqe(libc::POLLOUT, 4, true);
                let write_entry = self.build_write_sqe(tx_idx);
                self.push(poll_entry, 3, None)?;
                self.push(write_entry, 1, lease)?;
            } else {
                let write_entry = self.build_write_sqe(tx_idx);
                self.push(write_entry, 1, lease)?;
            }
            Self::submit_retry(self.ring.as_ref().unwrap())?;
        }
        Ok(())
    }

    fn shutdown(&mut self) -> Result<()> {
        if self.ring.is_none() {
            return Ok(());
        }
        if !self.rings_enabled {
            self.ring.take();
            return Ok(());
        }
        self.shutdown_attempted = true;
        self.closing = true;
        let mut pushed_cancel = false;
        for index in 0..4 {
            if self.active[index] && !self.cancel_sent[index] {
                let entry = opcode::AsyncCancel::new(index as u64 + 1)
                    .build()
                    .user_data(16 + index as u64);
                let ring = self.ring.as_mut().unwrap();
                // SAFETY: cancellation targets opaque user-data IDs of our own active entries.
                unsafe { ring.submission().push(&entry) }.map_err(|_| Error::Exhausted)?;
                self.cancel_sent[index] = true;
                pushed_cancel = true;
            }
        }
        if pushed_cancel {
            Self::submit_retry(self.ring.as_ref().unwrap())?;
        }
        let start = Instant::now();
        let mut terminal = None;
        while self.active.iter().any(|&v| v) {
            if let Err(error) = self.drain() {
                terminal.get_or_insert(error);
            }
            if start.elapsed() > Duration::from_secs(1) {
                return Err(Error::Timeout);
            }
            std::thread::yield_now();
        }
        if self.registered_fd {
            let _ = self.ring.as_ref().unwrap().submitter().unregister_files();
        }
        self.ring
            .as_ref()
            .unwrap()
            .submitter()
            .unregister_buffers()?;
        self.ring.take();
        terminal.map_or(Ok(()), Err)
    }
}

impl Drop for UringLink {
    fn drop(&mut self) {
        if !self.shutdown_attempted && self.ring.is_some() {
            let _ = self.shutdown();
        }
        if self.ring.is_some() {
            // Kernel ownership is uncertain. Bounded per-link quarantine prevents
            // allocator reuse while outstanding operations may still access pages.
            for slot in &mut self.tx {
                if let Some(b) = slot.take() {
                    std::mem::forget(b);
                }
            }
            if let Some(b) = self.rx.take() {
                std::mem::forget(b);
            }
            self.ring.take();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::TransportKind;
    use std::os::{fd::OwnedFd, unix::net::UnixStream};
    use usb4_proto::protocol::Kind;

    fn is_uring_unavailable(err: &Error) -> bool {
        match err {
            Error::Io(io) => {
                matches!(
                    io.raw_os_error(),
                    Some(libc::ENOSYS | libc::EACCES | libc::EPERM)
                ) || matches!(
                    io.kind(),
                    std::io::ErrorKind::Unsupported | std::io::ErrorKind::PermissionDenied
                )
            }
            _ => false,
        }
    }

    fn pair() -> Option<(UringLink, UringLink)> {
        let (a, b) = UnixStream::pair().unwrap();
        let caps = LinkCapabilities {
            peer: 1,
            speed_mbps: 40_000,
            rx_speed_mbps: 0,
            controller_group: 0,
            transport_kind: TransportKind::Emulated,
            kernel_copies: false,
            fixed_buffers: false,
            sqpoll: false,
            zero_copy_dma: false,
        };
        let open =
            |socket| match UringLink::from_file(File::from(OwnedFd::from(socket)), caps, false) {
                Ok(link) => Some(link),
                Err(err) if is_uring_unavailable(&err) => {
                    eprintln!("skipping io_uring test: {err}");
                    None
                }
                Err(err) => panic!("failed to initialize io_uring link: {err}"),
            };
        Some((open(a)?, open(b)?))
    }

    #[test]
    fn fixed_buffer_completion_and_cancel() {
        let Some((mut tx, mut rx)) = pair() else {
            return;
        };
        let mut header = FrameHeader::control(Kind::Data, 0, 1, 1);
        header.total = 8192;
        let packet = Packet::new(header, &[17; 8192]).unwrap();
        assert_eq!(tx.try_submit(&packet).unwrap(), Some(1));
        tx.flush().unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        let (mut sent, mut received) = (false, false);
        while !sent || !received {
            assert!(Instant::now() < deadline, "io_uring completion deadline");
            if let Some(Event::Sent(id, bytes)) = tx.poll().unwrap() {
                assert_eq!((id, bytes), (1, packet.header.wire_len()));
                sent = true;
            }
            if let Some(Event::Received(packet)) = rx.poll().unwrap() {
                assert_eq!(packet.data(), &[17; 8192]);
                received = true;
            }
            std::thread::yield_now();
        }
        assert!(rx.poll().unwrap().is_none());
        assert!(rx.active[0] || rx.active[2]);
        rx.shutdown().unwrap();
        assert!(rx.ring.is_none() && rx.leases.iter().all(Option::is_none));
    }

    #[test]
    fn peer_loss_reports_poll_error() {
        let Some((mut left, right)) = pair() else {
            return;
        };
        left.wait[0] = true;
        assert!(left.poll().unwrap().is_none());
        assert!(left.active[2]);
        drop(right);
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            assert!(Instant::now() < deadline, "io_uring poll-error deadline");
            match left.poll() {
                Err(Error::Io(error)) if error.raw_os_error() == Some(libc::EPIPE) => break,
                Ok(None) => std::thread::yield_now(),
                _ => panic!("expected error readiness on the retired peer"),
            }
        }
        left.shutdown().unwrap();
    }

    #[test]
    fn ping_pong_tx_and_ring_fd_wakeup() {
        let Some((mut tx, mut rx)) = pair() else {
            return;
        };
        assert_ne!(rx.raw_fd(), Some(rx.file.as_raw_fd()));
        assert!(!rx.has_pending_tx());
        // Arm RX ReadFixed so ring_fd wakes when data arrives.
        assert!(rx.poll().unwrap().is_none());
        let mut h = FrameHeader::control(Kind::Data, 0, 1, 1);
        h.total = 4096;
        let p = Packet::new(h, &[0x42; 4096]).unwrap();
        assert_eq!(tx.try_submit(&p).unwrap(), Some(1));
        tx.flush().unwrap();
        // Second packet must encode into the alternate ping-pong TX half while first may be in flight.
        assert_eq!(tx.try_submit(&p).unwrap(), Some(2));
        let mut pfd = libc::pollfd {
            fd: rx.raw_fd().unwrap(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: valid single initialized pollfd.
        let ready = unsafe { libc::poll(&mut pfd, 1, 1000) };
        assert!(ready > 0 && (pfd.revents & libc::POLLIN) != 0);
        let mut got = 0usize;
        let deadline = Instant::now() + Duration::from_secs(2);
        while got < 2 {
            assert!(Instant::now() < deadline, "ping-pong batch deadline");
            let _ = rx
                .poll_fast_batch(
                    8,
                    &mut |_h, payload| {
                        assert_eq!(payload, &[0x42; 4096]);
                        got += 1;
                        Ok(true)
                    },
                    &mut |_| Ok(()),
                )
                .unwrap();
            let _ = tx.poll().unwrap();
            tx.flush().unwrap();
        }
        tx.shutdown().unwrap();
        rx.shutdown().unwrap();
    }

    #[test]
    fn linked_poll_then_read_delivers_data() {
        let Some((mut tx, mut rx)) = pair() else {
            return;
        };
        rx.wait[0] = true;
        assert!(rx.poll().unwrap().is_none());
        assert!(rx.active[2] && rx.active[0]);
        let mut h = FrameHeader::control(Kind::Data, 0, 1, 1);
        h.total = 64;
        let p = Packet::new(h, &[0x7E; 64]).unwrap();
        assert!(tx.try_submit(&p).unwrap().is_some());
        tx.flush().unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        let mut got = false;
        while !got {
            assert!(Instant::now() < deadline, "linked poll+read deadline");
            let _ = rx
                .poll_fast_batch(
                    4,
                    &mut |_h, data| {
                        assert_eq!(data, &[0x7E; 64]);
                        got = true;
                        Ok(true)
                    },
                    &mut |_| Ok(()),
                )
                .unwrap();
            std::thread::yield_now();
        }
        tx.shutdown().unwrap();
        rx.shutdown().unwrap();
    }

    #[test]
    fn multi_frame_read_drains_via_poll_fast_without_stall() {
        let Some((mut tx, mut rx)) = pair() else {
            return;
        };
        for seq in 0..2u64 {
            let mut h = FrameHeader::control(Kind::Data, 0, 1, 1);
            h.request = seq;
            h.total = 128;
            let p = Packet::new(h, &[seq as u8 + 1; 128]).unwrap();
            assert!(tx.try_submit(&p).unwrap().is_some());
        }
        tx.flush().unwrap();

        let deadline = Instant::now() + Duration::from_secs(2);
        let mut got = Vec::new();
        while got.len() < 2 {
            assert!(Instant::now() < deadline, "multi-frame poll_fast stalled");
            let _ = rx
                .poll_fast(&mut |h, data| {
                    assert_eq!(data, &[h.request as u8 + 1; 128]);
                    got.push(h.request);
                    Ok(true)
                })
                .unwrap();
            std::thread::yield_now();
        }
        assert_eq!(got, vec![0, 1]);
        tx.shutdown().unwrap();
        rx.shutdown().unwrap();
    }
}
