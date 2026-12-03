use crate::{Event, FastPoll, LinkCapabilities, StreamTransport};
use std::{
    cell::{Cell, UnsafeCell},
    collections::VecDeque,
    os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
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

const RING_CAP: usize = 128;
const RX_SLAB_COUNT: usize = 8;
const RX_SLAB_BYTES: usize = MAX_FRAME * 16;

#[repr(C, align(64))]
struct AlignedIndex {
    val: AtomicUsize,
    _pad: [u8; 64 - std::mem::size_of::<AtomicUsize>()],
}

impl AlignedIndex {
    const fn new(v: usize) -> Self {
        Self {
            val: AtomicUsize::new(v),
            _pad: [0; 64 - std::mem::size_of::<AtomicUsize>()],
        }
    }
}

struct TxSlot {
    id: u64,
    header: FrameHeader,
    len: usize,
    payload: Box<[u8]>,
}

impl TxSlot {
    fn new() -> Self {
        Self {
            id: 0,
            header: FrameHeader::control(Kind::Ping, 0, 0, 0),
            len: 0,
            payload: vec![0u8; CHUNK].into_boxed_slice(),
        }
    }
}

#[derive(Clone, Copy)]
enum RxKind {
    Frame,
    Sent,
    Closed,
}

struct RxSlot {
    id: u64,
    kind: RxKind,
    header: FrameHeader,
    len: usize,
    payload: Box<[u8]>,
}

impl RxSlot {
    fn new() -> Self {
        Self {
            id: 0,
            kind: RxKind::Frame,
            header: FrameHeader::control(Kind::Ping, 0, 0, 0),
            len: 0,
            payload: vec![0u8; CHUNK].into_boxed_slice(),
        }
    }
}

struct SharedRings {
    tx_head: AlignedIndex,
    tx_tail: AlignedIndex,
    tx_slots: Box<[UnsafeCell<TxSlot>]>,
    rx_head: AlignedIndex,
    rx_tail: AlignedIndex,
    rx_slots: Box<[UnsafeCell<RxSlot>]>,
    worker_sleeping: AtomicBool,
    service_sleeping: AtomicBool,
    stop: AtomicBool,
    error: AtomicBool,
    cause: Mutex<Option<Error>>,
    tx_wake_fd: OwnedFd,
    rx_wake_fd: OwnedFd,
}

// SAFETY: SPSC protocol guarantees tx_slots are written only by the producer (Service)
// and read only by the consumer (Worker), and rx_slots vice versa, synchronized via
// Release/Acquire index updates; atomic flags and OwnedFds are thread-safe.
unsafe impl Sync for SharedRings {}

fn create_eventfd() -> Result<OwnedFd> {
    // SAFETY: valid eventfd flags; returned FD is newly owned if non-negative.
    let raw = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
    if raw < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    // SAFETY: raw is a live newly created eventfd descriptor.
    Ok(unsafe { OwnedFd::from_raw_fd(raw) })
}

fn wake_eventfd(fd: RawFd) {
    let val: u64 = 1;
    // SAFETY: val is initialized 8-byte stack buffer written to live eventfd.
    let _ = unsafe { libc::write(fd, (&val as *const u64).cast(), 8) };
}

fn drain_eventfd(fd: RawFd) {
    let mut val: u64 = 0;
    // SAFETY: val is initialized 8-byte stack buffer read from nonblocking eventfd.
    let _ = unsafe { libc::read(fd, (&mut val as *mut u64).cast(), 8) };
}

enum RingKind {
    Generic(Arc<SharedRings>),
    Direct(Arc<DirectRings>),
}

struct DirectTxSlot {
    header: FrameHeader,
    payload_len: usize,
    written: usize,
    frame: Box<[u8]>,
}

impl DirectTxSlot {
    fn new() -> Self {
        Self {
            header: FrameHeader::control(Kind::Ping, 0, 0, 0),
            payload_len: 0,
            written: 0,
            frame: vec![0u8; MAX_FRAME].into_boxed_slice(),
        }
    }
}

struct DirectRxSlot {
    kind: RxKind,
    slab: usize,
    start: usize,
    len: usize,
    header: FrameHeader,
}

impl DirectRxSlot {
    fn new() -> Self {
        Self {
            kind: RxKind::Frame,
            slab: 0,
            start: 0,
            len: 0,
            header: FrameHeader::control(Kind::Ping, 0, 0, 0),
        }
    }
}

struct DirectRings {
    tx_head: AlignedIndex,
    tx_tail: AlignedIndex,
    tx_slots: Box<[UnsafeCell<DirectTxSlot>]>,
    rx_head: AlignedIndex,
    rx_tail: AlignedIndex,
    rx_slots: Box<[UnsafeCell<DirectRxSlot>]>,
    rx_slabs: Box<[Box<[UnsafeCell<u8>]>]>,
    slab_live: [AlignedIndex; RX_SLAB_COUNT],
    tx_completed_bytes: AtomicU64,
    worker_sleeping: AtomicBool,
    service_sleeping: AtomicBool,
    stop: AtomicBool,
    error: AtomicBool,
    cause: Mutex<Option<Error>>,
    tx_wake_fd: OwnedFd,
    rx_wake_fd: OwnedFd,
}

// SAFETY: tx_slots are written strictly by Service between tx_tail and tx_head and read by
// Worker up to tx_head completion; rx_slots are written strictly by Worker and read by Service;
// rx_slabs disjoint byte regions ([0..prev_end] read-only for live frames, [end..] writable by
// Worker) are synchronized by slab_live refcounts and Release/Acquire indices.
unsafe impl Sync for DirectRings {}

/// Offloads per-link `read()`, `write()`, `flush()`, and CRC32 encode/decode onto a
/// dedicated OS thread communicating over lock-free cache-aligned SPSC rings.
pub struct ThreadedLink {
    caps: LinkCapabilities,
    mode: RingKind,
    cached_tx_head: Cell<usize>,
    next_tx_id: u64,
    pool: usb4_proto::protocol::PacketPool,
    handle: Option<JoinHandle<()>>,
}

impl ThreadedLink {
    pub fn spawn(mut backend: Box<dyn StreamTransport>, spin_us: u64) -> Result<Self> {
        let caps = backend.capabilities();
        let tx_wake_fd = create_eventfd()?;
        let rx_wake_fd = create_eventfd()?;
        let tx_slots: Vec<UnsafeCell<TxSlot>> = (0..RING_CAP)
            .map(|_| UnsafeCell::new(TxSlot::new()))
            .collect();
        let rx_slots: Vec<UnsafeCell<RxSlot>> = (0..RING_CAP)
            .map(|_| UnsafeCell::new(RxSlot::new()))
            .collect();
        let rings = Arc::new(SharedRings {
            tx_head: AlignedIndex::new(0),
            tx_tail: AlignedIndex::new(0),
            tx_slots: tx_slots.into_boxed_slice(),
            rx_head: AlignedIndex::new(0),
            rx_tail: AlignedIndex::new(0),
            rx_slots: rx_slots.into_boxed_slice(),
            worker_sleeping: AtomicBool::new(false),
            service_sleeping: AtomicBool::new(false),
            stop: AtomicBool::new(false),
            error: AtomicBool::new(false),
            cause: Mutex::new(None),
            tx_wake_fd,
            rx_wake_fd,
        });
        let r = rings.clone();
        let handle = thread::Builder::new()
            .name(format!("u4rd-link-{}", caps.peer))
            .spawn(move || {
                if let Err(e) = worker_loop(&mut *backend, &r, spin_us) {
                    *r.cause.lock().unwrap() = Some(e);
                    r.error.store(true, Ordering::Release);
                    wake_eventfd(r.rx_wake_fd.as_raw_fd());
                }
                let _ = backend.shutdown();
            })?;
        Ok(Self {
            caps,
            mode: RingKind::Generic(rings),
            cached_tx_head: Cell::new(0),
            next_tx_id: 1,
            pool: usb4_proto::protocol::PacketPool::new(RING_CAP),
            handle: Some(handle),
        })
    }

    /// Spawn a zero-copy stream worker directly over an opened `USB4STREAM` descriptor.
    pub fn spawn_stream(
        file: std::fs::File,
        caps: LinkCapabilities,
        spin_us: u64,
        poll_ready: bool,
    ) -> Result<Self> {
        let tx_wake_fd = create_eventfd()?;
        let rx_wake_fd = create_eventfd()?;
        let tx_slots: Vec<UnsafeCell<DirectTxSlot>> = (0..RING_CAP)
            .map(|_| UnsafeCell::new(DirectTxSlot::new()))
            .collect();
        let rx_slots: Vec<UnsafeCell<DirectRxSlot>> = (0..RING_CAP)
            .map(|_| UnsafeCell::new(DirectRxSlot::new()))
            .collect();
        let rx_slabs: Vec<Box<[UnsafeCell<u8>]>> = (0..RX_SLAB_COUNT)
            .map(|_| {
                (0..RX_SLAB_BYTES)
                    .map(|_| UnsafeCell::new(0u8))
                    .collect::<Vec<_>>()
                    .into_boxed_slice()
            })
            .collect();
        let rings = Arc::new(DirectRings {
            tx_head: AlignedIndex::new(0),
            tx_tail: AlignedIndex::new(0),
            tx_slots: tx_slots.into_boxed_slice(),
            rx_head: AlignedIndex::new(0),
            rx_tail: AlignedIndex::new(0),
            rx_slots: rx_slots.into_boxed_slice(),
            rx_slabs: rx_slabs.into_boxed_slice(),
            slab_live: std::array::from_fn(|_| AlignedIndex::new(0)),
            tx_completed_bytes: AtomicU64::new(0),
            worker_sleeping: AtomicBool::new(false),
            service_sleeping: AtomicBool::new(false),
            stop: AtomicBool::new(false),
            error: AtomicBool::new(false),
            cause: Mutex::new(None),
            tx_wake_fd,
            rx_wake_fd,
        });
        let r = rings.clone();
        let handle = thread::Builder::new()
            .name(format!("u4rd-link-{}", caps.peer))
            .spawn(move || {
                if let Err(e) = stream_worker_loop(&file, &r, spin_us, poll_ready) {
                    *r.cause.lock().unwrap() = Some(e);
                    r.error.store(true, Ordering::Release);
                    wake_eventfd(r.rx_wake_fd.as_raw_fd());
                }
            })?;
        Ok(Self {
            caps,
            mode: RingKind::Direct(rings),
            cached_tx_head: Cell::new(0),
            next_tx_id: 1,
            pool: usb4_proto::protocol::PacketPool::new(RING_CAP),
            handle: Some(handle),
        })
    }
}

impl Drop for ThreadedLink {
    fn drop(&mut self) {
        let _ = self.shutdown();
    }
}

fn worker_loop(backend: &mut dyn StreamTransport, r: &SharedRings, spin_us: u64) -> Result<()> {
    let budget = Duration::from_micros(spin_us);
    let mut active = Instant::now();
    let mut spinning = true;
    let link_fd = backend.raw_fd();
    let busy_poll = link_fd.is_none();
    let tx_wake = r.tx_wake_fd.as_raw_fd();
    let rx_wake = r.rx_wake_fd.as_raw_fd();
    let mut idle_spins: u32 = 0;
    let mut pending_ids = VecDeque::with_capacity(RING_CAP);

    while !r.stop.load(Ordering::Acquire) {
        let mut progressed = false;

        // 1. Drain TX SPSC slots into backend and flush kernel DMA ring.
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

        // Under busy_poll=1, a read() on an empty RX ring spins briefly in the kernel
        // driver; if more TX slots are already waiting, keep feeding TX first.
        if busy_poll
            && submitted_any
            && r.tx_tail.val.load(Ordering::Acquire) != tx_h
            && backend.can_submit_direct()
        {
            idle_spins = 0;
            active = Instant::now();
            continue;
        }

        // 2. Drain RX frames and sent completions from backend into RX SPSC.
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
                wake_eventfd(rx_wake);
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
        if spinning {
            idle_spins = idle_spins.wrapping_add(1);
            if (idle_spins & 31) != 0 || active.elapsed() < budget {
                if !busy_poll {
                    // Brief backoff so IRQ-driven streams do not hammer kernel read() -> mutex_trylock.
                    for _ in 0..4 {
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

        // Brief ppoll wait on link RX + TX wakeup eventfd.
        r.worker_sleeping.store(true, Ordering::SeqCst);
        fence(Ordering::SeqCst);
        if r.tx_head.val.load(Ordering::Acquire) != r.tx_tail.val.load(Ordering::Acquire)
            || r.stop.load(Ordering::Acquire)
        {
            r.worker_sleeping.store(false, Ordering::Relaxed);
            spinning = true;
            active = Instant::now();
            continue;
        }
        let mut fds = [
            libc::pollfd {
                fd: tx_wake,
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: link_fd.unwrap_or(-1),
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        let nfds = if link_fd.is_some() { 2 } else { 1 };
        let ts = libc::timespec {
            tv_sec: 0,
            tv_nsec: if link_fd.is_some() {
                10_000_000
            } else {
                25_000
            },
        };
        // SAFETY: fds has length nfds and ts is initialized.
        let ready = unsafe { libc::ppoll(fds.as_mut_ptr(), nfds, &ts, std::ptr::null()) };
        r.worker_sleeping.store(false, Ordering::Release);
        if ready < 0 {
            let error = std::io::Error::last_os_error();
            if error.kind() != std::io::ErrorKind::Interrupted {
                return Err(error.into());
            }
        }
        if ready > 0 && fds[1].revents & (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL) != 0 {
            return Err(std::io::Error::from_raw_os_error(libc::EPIPE).into());
        }
        if ready > 0 && (fds[0].revents & libc::POLLIN) != 0 {
            drain_eventfd(tx_wake);
        }
        if ready > 0 {
            active = Instant::now();
            spinning = true;
        }
    }
    Ok(())
}

fn stream_worker_loop(
    file: &std::fs::File,
    r: &DirectRings,
    spin_us: u64,
    poll_ready: bool,
) -> Result<()> {
    let fd = file.as_raw_fd();
    let budget = Duration::from_micros(spin_us);
    let mut active = Instant::now();
    let mut spinning = true;
    let tx_wake = r.tx_wake_fd.as_raw_fd();
    let rx_wake = r.rx_wake_fd.as_raw_fd();
    let mut idle_spins: u32 = 0;
    let mut encoded_t: usize = 0;
    let mut framer = Framer::default();
    let mut cur_slab: usize = 0;
    let mut rx_t = r.rx_tail.val.load(Ordering::Relaxed);
    let mut eof = false;
    let mut closed_pushed = false;

    while !r.stop.load(Ordering::Acquire) {
        let mut progressed = false;

        // 1. Encode each TX batch right before write/writev so frames stay hot in L2 cache.
        let mut tx_h = r.tx_head.val.load(Ordering::Relaxed);
        let tx_t = r.tx_tail.val.load(Ordering::Acquire);
        let mut completed_bytes: u64 = 0;
        let mut tx_done_count = 0usize;
        while tx_h != tx_t && tx_done_count < 4 {
            let count = tx_t.wrapping_sub(tx_h).min(8);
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
                Packet::encode_header_and_crc(&mut slot.frame, &h)?;
                slot.written = 0;
                encoded_t = encoded_t.wrapping_add(1);
            }
            let n = if count == 1 {
                let idx = tx_h & (RING_CAP - 1);
                // SAFETY: Worker exclusively owns slots in [tx_h..tx_t).
                let slot = unsafe { &*r.tx_slots[idx].get() };
                let total = HEADER + slot.payload_len;
                let rem = total - slot.written;
                // SAFETY: slot.frame stays live and immutable until tx_head advances past idx.
                unsafe { libc::write(fd, slot.frame.as_ptr().add(slot.written).cast(), rem) }
            } else {
                let mut iovs: [libc::iovec; 8] = [libc::iovec {
                    iov_base: std::ptr::null_mut(),
                    iov_len: 0,
                }; 8];
                for (k, iov) in iovs[..count].iter_mut().enumerate() {
                    let idx = tx_h.wrapping_add(k) & (RING_CAP - 1);
                    // SAFETY: Worker exclusively owns slots in [tx_h..tx_t).
                    let slot = unsafe { &*r.tx_slots[idx].get() };
                    let total = HEADER + slot.payload_len;
                    let rem = total - slot.written;
                    // SAFETY: slot.frame stays live and immutable until tx_head advances past idx.
                    iov.iov_base = unsafe { slot.frame.as_ptr().add(slot.written) }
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
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted
                ) {
                    break;
                }
                return Err(err.into());
            }
            let mut rem_written = n as usize;
            while rem_written > 0 && tx_h != tx_t {
                let idx = tx_h & (RING_CAP - 1);
                // SAFETY: Worker exclusively updates slot.written until advancing tx_head.
                let slot = unsafe { &mut *r.tx_slots[idx].get() };
                let total = HEADER + slot.payload_len;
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
                wake_eventfd(rx_wake);
            }
        }

        if !poll_ready && completed_bytes > 0 && r.tx_tail.val.load(Ordering::Acquire) != tx_h {
            idle_spins = 0;
            spinning = true;
            active = Instant::now();
            continue;
        }

        // 2. Read directly into the active RX slab and publish frame descriptors zero-copy.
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
                wake_eventfd(rx_wake);
            }
        }
        if eof && closed_pushed {
            break;
        }

        if progressed {
            idle_spins = 0;
            spinning = true;
            if r.tx_tail.val.load(Ordering::Acquire) == tx_h {
                active = Instant::now();
            }
            continue;
        }
        if spinning {
            idle_spins = idle_spins.wrapping_add(1);
            if (idle_spins & 31) != 0 || active.elapsed() < budget {
                if poll_ready {
                    for _ in 0..4 {
                        std::hint::spin_loop();
                        if r.tx_tail.val.load(Ordering::Acquire) != tx_h {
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

        r.worker_sleeping.store(true, Ordering::SeqCst);
        fence(Ordering::SeqCst);
        if r.tx_head.val.load(Ordering::Acquire) != r.tx_tail.val.load(Ordering::Acquire)
            || r.stop.load(Ordering::Acquire)
        {
            r.worker_sleeping.store(false, Ordering::Relaxed);
            spinning = true;
            active = Instant::now();
            continue;
        }
        let mut fds = [
            libc::pollfd {
                fd: tx_wake,
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: if poll_ready { fd } else { -1 },
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        let nfds = if poll_ready { 2 } else { 1 };
        let ts = libc::timespec {
            tv_sec: 0,
            tv_nsec: if poll_ready { 10_000_000 } else { 25_000 },
        };
        // SAFETY: fds has length nfds and ts is initialized.
        let ready = unsafe { libc::ppoll(fds.as_mut_ptr(), nfds, &ts, std::ptr::null()) };
        r.worker_sleeping.store(false, Ordering::Release);
        if ready < 0 {
            let error = std::io::Error::last_os_error();
            if error.kind() != std::io::ErrorKind::Interrupted {
                return Err(error.into());
            }
        }
        if ready > 0
            && poll_ready
            && fds[1].revents & (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL) != 0
        {
            return Err(std::io::Error::from_raw_os_error(libc::EPIPE).into());
        }
        if ready > 0 && (fds[0].revents & libc::POLLIN) != 0 {
            drain_eventfd(tx_wake);
        }
        if ready > 0 {
            active = Instant::now();
            spinning = true;
        }
    }
    Ok(())
}

impl StreamTransport for ThreadedLink {
    fn capabilities(&self) -> LinkCapabilities {
        self.caps
    }

    fn raw_fd(&self) -> Option<RawFd> {
        Some(match &self.mode {
            RingKind::Generic(r) => r.rx_wake_fd.as_raw_fd(),
            RingKind::Direct(r) => r.rx_wake_fd.as_raw_fd(),
        })
    }

    fn drain_completed_bytes(&mut self) -> u64 {
        match &self.mode {
            RingKind::Generic(_) => 0,
            RingKind::Direct(r) => r.tx_completed_bytes.swap(0, Ordering::AcqRel),
        }
    }

    fn set_consumer_sleeping(&self, sleeping: bool) {
        let ord = if sleeping {
            Ordering::SeqCst
        } else {
            Ordering::Release
        };
        match &self.mode {
            RingKind::Generic(r) => r.service_sleeping.store(sleeping, ord),
            RingKind::Direct(r) => r.service_sleeping.store(sleeping, ord),
        }
    }

    fn has_pending_rx(&self) -> bool {
        match &self.mode {
            RingKind::Generic(r) => {
                r.error.load(Ordering::SeqCst)
                    || r.rx_head.val.load(Ordering::Relaxed) != r.rx_tail.val.load(Ordering::SeqCst)
            }
            RingKind::Direct(r) => {
                r.error.load(Ordering::SeqCst)
                    || r.rx_head.val.load(Ordering::Relaxed) != r.rx_tail.val.load(Ordering::SeqCst)
                    || r.tx_completed_bytes.load(Ordering::SeqCst) != 0
            }
        }
    }

    fn drain_wake_fd(&self) {
        let fd = match &self.mode {
            RingKind::Generic(r) => r.rx_wake_fd.as_raw_fd(),
            RingKind::Direct(r) => r.rx_wake_fd.as_raw_fd(),
        };
        drain_eventfd(fd);
    }

    fn can_submit_direct(&self) -> bool {
        let (error, tx_head, tx_tail) = match &self.mode {
            RingKind::Generic(r) => (&r.error, &r.tx_head, &r.tx_tail),
            RingKind::Direct(r) => (&r.error, &r.tx_head, &r.tx_tail),
        };
        if error.load(Ordering::Acquire) {
            return false;
        }
        let t = tx_tail.val.load(Ordering::Relaxed);
        if t.wrapping_sub(self.cached_tx_head.get()) < RING_CAP {
            return true;
        }
        let h = tx_head.val.load(Ordering::Acquire);
        self.cached_tx_head.set(h);
        t.wrapping_sub(h) < RING_CAP
    }

    fn can_submit_data(&self) -> bool {
        let (error, tx_head, tx_tail) = match &self.mode {
            RingKind::Generic(r) => (&r.error, &r.tx_head, &r.tx_tail),
            RingKind::Direct(r) => (&r.error, &r.tx_head, &r.tx_tail),
        };
        if error.load(Ordering::Acquire) {
            return false;
        }
        let t = tx_tail.val.load(Ordering::Relaxed);
        if t.wrapping_sub(self.cached_tx_head.get()) < RING_CAP - 8 {
            return true;
        }
        let h = tx_head.val.load(Ordering::Acquire);
        self.cached_tx_head.set(h);
        t.wrapping_sub(h) < RING_CAP - 8
    }

    fn try_submit(&mut self, p: &Packet) -> Result<Option<u64>> {
        self.try_submit_with(&p.header, &mut |out| {
            out.copy_from_slice(p.data());
            Ok(())
        })
    }

    fn try_submit_with(
        &mut self,
        header: &FrameHeader,
        fill: &mut dyn FnMut(&mut [u8]) -> Result<()>,
    ) -> Result<Option<u64>> {
        let len = header.length as usize;
        if len > CHUNK {
            return Err(Error::Protocol("payload exceeds chunk"));
        }
        let cap = if header.kind.is_data_plane() {
            RING_CAP - 8
        } else {
            RING_CAP
        };
        match &self.mode {
            RingKind::Generic(r) => {
                if r.error.load(Ordering::Acquire) {
                    return Err(r
                        .cause
                        .lock()
                        .unwrap()
                        .take()
                        .unwrap_or(Error::Disconnected));
                }
                let t = r.tx_tail.val.load(Ordering::Relaxed);
                if t.wrapping_sub(self.cached_tx_head.get()) >= cap {
                    let h = r.tx_head.val.load(Ordering::Acquire);
                    self.cached_tx_head.set(h);
                    if t.wrapping_sub(h) >= cap {
                        return Ok(None);
                    }
                }
                let id = self.next_tx_id;
                self.next_tx_id = id.checked_add(1).ok_or(Error::Exhausted)?;
                let idx = t & (RING_CAP - 1);
                // SAFETY: Service exclusively writes tx_slots[tx_tail] while ring is non-full.
                let slot = unsafe { &mut *r.tx_slots[idx].get() };
                slot.id = id;
                slot.header = *header;
                slot.len = len;
                fill(&mut slot.payload[..len])?;
                r.tx_tail.val.store(t.wrapping_add(1), Ordering::Release);
                fence(Ordering::SeqCst);
                if r.worker_sleeping.load(Ordering::Relaxed) {
                    wake_eventfd(r.tx_wake_fd.as_raw_fd());
                }
                Ok(Some(id))
            }
            RingKind::Direct(r) => {
                if r.error.load(Ordering::Acquire) {
                    return Err(r
                        .cause
                        .lock()
                        .unwrap()
                        .take()
                        .unwrap_or(Error::Disconnected));
                }
                let t = r.tx_tail.val.load(Ordering::Relaxed);
                if t.wrapping_sub(self.cached_tx_head.get()) >= cap {
                    let h = r.tx_head.val.load(Ordering::Acquire);
                    self.cached_tx_head.set(h);
                    if t.wrapping_sub(h) >= cap {
                        return Ok(None);
                    }
                }
                let id = self.next_tx_id;
                self.next_tx_id = id.checked_add(1).ok_or(Error::Exhausted)?;
                let idx = t & (RING_CAP - 1);
                // SAFETY: Service exclusively writes tx_slots[tx_tail] while ring is non-full.
                let slot = unsafe { &mut *r.tx_slots[idx].get() };
                slot.header = *header;
                slot.payload_len = len;
                slot.written = 0;
                fill(&mut slot.frame[HEADER..HEADER + len])?;
                r.tx_tail.val.store(t.wrapping_add(1), Ordering::Release);
                fence(Ordering::SeqCst);
                if r.worker_sleeping.load(Ordering::Relaxed) {
                    wake_eventfd(r.tx_wake_fd.as_raw_fd());
                }
                Ok(Some(id))
            }
        }
    }

    fn poll(&mut self) -> Result<Option<Event>> {
        match self.poll_fast(&mut |_, _| Ok(false))? {
            FastPoll::Event(e) => Ok(Some(e)),
            FastPoll::Delivered | FastPoll::None => Ok(None),
        }
    }

    fn poll_fast(
        &mut self,
        on_rx: &mut dyn FnMut(FrameHeader, &[u8]) -> Result<bool>,
    ) -> Result<FastPoll> {
        match &self.mode {
            RingKind::Generic(r) => {
                if r.error.load(Ordering::Acquire) {
                    return Err(r
                        .cause
                        .lock()
                        .unwrap()
                        .take()
                        .unwrap_or(Error::Disconnected));
                }
                let h = r.rx_head.val.load(Ordering::Relaxed);
                let t = r.rx_tail.val.load(Ordering::Acquire);
                if h == t {
                    return Ok(FastPoll::None);
                }
                let idx = h & (RING_CAP - 1);
                // SAFETY: Service exclusively reads rx_slots[rx_head] between rx_head and rx_tail.
                let slot = unsafe { &*r.rx_slots[idx].get() };
                let res = match slot.kind {
                    RxKind::Frame => {
                        if on_rx(slot.header, &slot.payload[..slot.len])? {
                            FastPoll::Delivered
                        } else {
                            FastPoll::Event(Event::Received(
                                self.pool.packet(slot.header, &slot.payload[..slot.len])?,
                            ))
                        }
                    }
                    RxKind::Sent => FastPoll::Event(Event::Sent(slot.id, slot.len)),
                    RxKind::Closed => FastPoll::Event(Event::Closed),
                };
                r.rx_head.val.store(h.wrapping_add(1), Ordering::Release);
                Ok(res)
            }
            RingKind::Direct(r) => {
                if r.error.load(Ordering::Acquire) {
                    return Err(r
                        .cause
                        .lock()
                        .unwrap()
                        .take()
                        .unwrap_or(Error::Disconnected));
                }
                let h = r.rx_head.val.load(Ordering::Relaxed);
                let t = r.rx_tail.val.load(Ordering::Acquire);
                if h == t {
                    return Ok(FastPoll::None);
                }
                let idx = h & (RING_CAP - 1);
                // SAFETY: Service exclusively reads rx_slots[rx_head] between rx_head and rx_tail.
                let slot = unsafe { &*r.rx_slots[idx].get() };
                let res = match slot.kind {
                    RxKind::Frame => {
                        let slab = slot.slab;
                        // SAFETY: Worker published [start..start+len] via rx_tail Release and
                        // keeps slab_live[slab] > 0 until we decrement below.
                        let payload = unsafe {
                            std::slice::from_raw_parts(
                                r.rx_slabs[slab][slot.start].get() as *const u8,
                                slot.len,
                            )
                        };
                        let outcome = if on_rx(slot.header, payload)? {
                            Ok(FastPoll::Delivered)
                        } else {
                            self.pool
                                .packet(slot.header, payload)
                                .map(|p| FastPoll::Event(Event::Received(p)))
                        };
                        r.slab_live[slab].val.fetch_sub(1, Ordering::Release);
                        outcome?
                    }
                    RxKind::Sent => unreachable!(),
                    RxKind::Closed => FastPoll::Event(Event::Closed),
                };
                r.rx_head.val.store(h.wrapping_add(1), Ordering::Release);
                Ok(res)
            }
        }
    }

    fn poll_fast_batch(
        &mut self,
        max: usize,
        on_rx: &mut dyn FnMut(FrameHeader, &[u8]) -> Result<bool>,
        on_event: &mut dyn FnMut(Event) -> Result<()>,
    ) -> Result<usize> {
        match &self.mode {
            RingKind::Generic(r) => {
                if r.error.load(Ordering::Acquire) {
                    return Err(r
                        .cause
                        .lock()
                        .unwrap()
                        .take()
                        .unwrap_or(Error::Disconnected));
                }
                let start_h = r.rx_head.val.load(Ordering::Relaxed);
                let t = r.rx_tail.val.load(Ordering::Acquire);
                if start_h == t {
                    return Ok(0);
                }
                struct GenericGuard<'a> {
                    r: &'a SharedRings,
                    h: usize,
                    start_h: usize,
                }
                impl Drop for GenericGuard<'_> {
                    fn drop(&mut self) {
                        if self.h != self.start_h {
                            self.r.rx_head.val.store(self.h, Ordering::Release);
                        }
                    }
                }
                let mut guard = GenericGuard {
                    r,
                    h: start_h,
                    start_h,
                };
                let mut count = 0usize;
                while count < max && guard.h != t {
                    let idx = guard.h & (RING_CAP - 1);
                    // SAFETY: Service exclusively reads rx_slots[rx_head] between rx_head and rx_tail.
                    let slot = unsafe { &*r.rx_slots[idx].get() };
                    match slot.kind {
                        RxKind::Frame => {
                            let payload = &slot.payload[..slot.len];
                            if on_rx(slot.header, payload)? {
                                guard.h = guard.h.wrapping_add(1);
                                count += 1;
                            } else {
                                let p = self.pool.packet(slot.header, payload)?;
                                guard.h = guard.h.wrapping_add(1);
                                count += 1;
                                on_event(Event::Received(p))?;
                            }
                        }
                        RxKind::Sent => {
                            let ev = Event::Sent(slot.id, slot.len);
                            guard.h = guard.h.wrapping_add(1);
                            count += 1;
                            on_event(ev)?;
                        }
                        RxKind::Closed => {
                            guard.h = guard.h.wrapping_add(1);
                            count += 1;
                            on_event(Event::Closed)?;
                            break;
                        }
                    }
                }
                Ok(count)
            }
            RingKind::Direct(r) => {
                if r.error.load(Ordering::Acquire) {
                    return Err(r
                        .cause
                        .lock()
                        .unwrap()
                        .take()
                        .unwrap_or(Error::Disconnected));
                }
                let start_h = r.rx_head.val.load(Ordering::Relaxed);
                let t = r.rx_tail.val.load(Ordering::Acquire);
                if start_h == t {
                    return Ok(0);
                }
                struct DirectGuard<'a> {
                    r: &'a DirectRings,
                    h: usize,
                    start_h: usize,
                    slab_dec: [usize; RX_SLAB_COUNT],
                }
                impl Drop for DirectGuard<'_> {
                    fn drop(&mut self) {
                        for (slab, &dec) in self.slab_dec.iter().enumerate() {
                            if dec > 0 {
                                self.r.slab_live[slab].val.fetch_sub(dec, Ordering::Release);
                            }
                        }
                        if self.h != self.start_h {
                            self.r.rx_head.val.store(self.h, Ordering::Release);
                        }
                    }
                }
                let mut guard = DirectGuard {
                    r,
                    h: start_h,
                    start_h,
                    slab_dec: [0; RX_SLAB_COUNT],
                };
                let mut count = 0usize;
                while count < max && guard.h != t {
                    let idx = guard.h & (RING_CAP - 1);
                    // SAFETY: Service exclusively reads rx_slots[rx_head] between rx_head and rx_tail.
                    let slot = unsafe { &*r.rx_slots[idx].get() };
                    match slot.kind {
                        RxKind::Frame => {
                            let slab = slot.slab;
                            // SAFETY: Worker published [start..start+len] via rx_tail Release and
                            // keeps slab_live[slab] > 0 until DirectGuard::drop decrements below.
                            let payload = unsafe {
                                std::slice::from_raw_parts(
                                    r.rx_slabs[slab][slot.start].get() as *const u8,
                                    slot.len,
                                )
                            };
                            if on_rx(slot.header, payload)? {
                                guard.slab_dec[slab] += 1;
                                guard.h = guard.h.wrapping_add(1);
                                count += 1;
                            } else {
                                let p = self.pool.packet(slot.header, payload)?;
                                guard.slab_dec[slab] += 1;
                                guard.h = guard.h.wrapping_add(1);
                                count += 1;
                                on_event(Event::Received(p))?;
                            }
                        }
                        RxKind::Sent => unreachable!(),
                        RxKind::Closed => {
                            guard.h = guard.h.wrapping_add(1);
                            count += 1;
                            on_event(Event::Closed)?;
                            break;
                        }
                    }
                }
                Ok(count)
            }
        }
    }

    fn flush(&mut self) -> Result<()> {
        let (worker_sleeping, tx_head, tx_tail, tx_wake_fd) = match &self.mode {
            RingKind::Generic(r) => (
                &r.worker_sleeping,
                &r.tx_head,
                &r.tx_tail,
                r.tx_wake_fd.as_raw_fd(),
            ),
            RingKind::Direct(r) => (
                &r.worker_sleeping,
                &r.tx_head,
                &r.tx_tail,
                r.tx_wake_fd.as_raw_fd(),
            ),
        };
        if worker_sleeping.load(Ordering::Acquire)
            && tx_head.val.load(Ordering::Acquire) != tx_tail.val.load(Ordering::Acquire)
        {
            wake_eventfd(tx_wake_fd);
        }
        Ok(())
    }

    fn shutdown(&mut self) -> Result<()> {
        match &self.mode {
            RingKind::Generic(r) => {
                r.stop.store(true, Ordering::Release);
                wake_eventfd(r.tx_wake_fd.as_raw_fd());
            }
            RingKind::Direct(r) => {
                r.stop.store(true, Ordering::Release);
                wake_eventfd(r.tx_wake_fd.as_raw_fd());
            }
        }
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::TransportKind;
    use std::os::unix::net::UnixStream;

    fn test_caps(peer: u32) -> LinkCapabilities {
        LinkCapabilities {
            peer,
            speed_mbps: 40_000,
            controller_group: 0,
            transport_kind: TransportKind::Emulated,
            kernel_copies: false,
            fixed_buffers: false,
            sqpoll: false,
            zero_copy_dma: false,
        }
    }

    fn spawn_stream_pair(spin_us: u64) -> (ThreadedLink, ThreadedLink) {
        let (a, b) = UnixStream::pair().unwrap();
        a.set_nonblocking(true).unwrap();
        b.set_nonblocking(true).unwrap();
        let link_a = ThreadedLink::spawn_stream(
            std::fs::File::from(OwnedFd::from(a)),
            test_caps(1),
            spin_us,
            true,
        )
        .unwrap();
        let link_b = ThreadedLink::spawn_stream(
            std::fs::File::from(OwnedFd::from(b)),
            test_caps(0),
            spin_us,
            true,
        )
        .unwrap();
        (link_a, link_b)
    }

    #[test]
    fn idle_stream_worker_sleeps_without_spinning_and_wakes() {
        let (mut a, mut b) = spawn_stream_pair(50);
        // Let the initial spin budget elapse so both workers enter ppoll sleep.
        std::thread::sleep(Duration::from_millis(5));
        let RingKind::Direct(ra) = &a.mode else {
            unreachable!();
        };
        let RingKind::Direct(rb) = &b.mode else {
            unreachable!();
        };
        assert!(ra.worker_sleeping.load(Ordering::Acquire));
        assert!(rb.worker_sleeping.load(Ordering::Acquire));

        let mut hdr = FrameHeader::control(Kind::Data, 0, 1, 7);
        hdr.total = 4;
        hdr.length = 4;
        assert!(
            a.try_submit_with(&hdr, &mut |out| {
                out.copy_from_slice(b"ping");
                Ok(())
            })
            .unwrap()
            .is_some()
        );
        a.flush().unwrap();

        let deadline = Instant::now() + Duration::from_secs(2);
        let mut received = None;
        while received.is_none() {
            assert!(Instant::now() < deadline, "idle worker wakeup timed out");
            let _ = b
                .poll_fast_batch(
                    8,
                    &mut |h, payload| {
                        received = Some((h.kind, payload.to_vec()));
                        Ok(true)
                    },
                    &mut |_| Ok(()),
                )
                .unwrap();
            std::thread::yield_now();
        }
        assert_eq!(received, Some((Kind::Data, b"ping".to_vec())));
    }

    #[test]
    fn poll_fast_batch_drains_burst_and_releases_slabs_on_error() {
        let (mut a, mut b) = spawn_stream_pair(200);
        let payload = vec![0xA5u8; 1024];
        for seq in 0..16u64 {
            let mut hdr = FrameHeader::control(Kind::Data, 0, 1, 9);
            hdr.request = seq;
            hdr.total = payload.len() as u64;
            hdr.length = payload.len() as u32;
            assert!(
                a.try_submit_with(&hdr, &mut |out| {
                    out.copy_from_slice(&payload);
                    Ok(())
                })
                .unwrap()
                .is_some()
            );
        }
        a.flush().unwrap();

        let deadline = Instant::now() + Duration::from_secs(2);
        let mut got = Vec::new();
        while got.len() < 8 {
            assert!(Instant::now() < deadline, "burst delivery timed out");
            let err = b.poll_fast_batch(
                16,
                &mut |h, data| {
                    assert_eq!(data, payload.as_slice());
                    if got.len() == 4 {
                        return Err(Error::Disconnected);
                    }
                    got.push(h.request);
                    Ok(true)
                },
                &mut |_| Ok(()),
            );
            if err.is_err() {
                break;
            }
            std::thread::yield_now();
        }
        // Drain remaining frames after callback error to ensure slab refcounts and rx_head
        // stay consistent and the remaining 12 frames arrive intact.
        while got.len() < 16 {
            assert!(Instant::now() < deadline, "post-error drain timed out");
            let _ = b
                .poll_fast_batch(
                    16,
                    &mut |h, data| {
                        assert_eq!(data, payload.as_slice());
                        got.push(h.request);
                        Ok(true)
                    },
                    &mut |_| Ok(()),
                )
                .unwrap();
            std::thread::yield_now();
        }
        assert_eq!(got, (0..16).collect::<Vec<_>>());
        let RingKind::Direct(rb) = &b.mode else {
            unreachable!();
        };
        assert!(!b.has_pending_rx());
        assert!(
            rb.slab_live
                .iter()
                .all(|s| s.val.load(Ordering::Acquire) == 0)
        );
    }
}
