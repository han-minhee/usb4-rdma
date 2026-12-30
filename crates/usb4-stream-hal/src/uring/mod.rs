//! Registered-buffer `io_uring` adapter with ping-pong TX/RX halves and linked poll->read.
use crate::LinkCapabilities;
use io_uring::IoUring;
use std::{collections::VecDeque, fs::File, ops::Range, os::fd::AsRawFd, ptr::NonNull, sync::Arc};
use usb4_proto::{
    Error, Result,
    framer::Framer,
    protocol::{MAX_FRAME, PacketPool},
};

mod sqe;
#[cfg(test)]
mod tests;
mod transport;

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

    pub(super) fn ensure_enabled(&mut self) -> Result<()> {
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

    pub(super) fn submit_retry(ring: &IoUring) -> Result<()> {
        loop {
            match ring.submit() {
                Ok(_) => return Ok(()),
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e.into()),
            }
        }
    }

    pub(super) fn has_tx_space(&mut self, needed: usize) -> bool {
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
}

impl Drop for UringLink {
    fn drop(&mut self) {
        if !self.shutdown_attempted && self.ring.is_some() {
            let _ = crate::StreamTransport::shutdown(self);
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
