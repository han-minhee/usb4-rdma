use crate::os::WakeChannel;
use crate::{LinkCapabilities, StreamTransport};
use std::{
    cell::{Cell, UnsafeCell},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread::{self, JoinHandle},
};
use usb4_proto::Result;

mod rings;
use rings::*;
mod worker;
use worker::*;
#[cfg(test)]
mod tests;
mod transport;
#[cfg(all(target_os = "linux", feature = "uring"))]
mod uring_worker;

/// Offloads per-link `read()`, `write()`, `flush()`, and CRC32 encode/decode onto a
/// dedicated OS thread communicating over lock-free cache-aligned SPSC rings.
pub struct ThreadedLink {
    caps: LinkCapabilities,
    mode: RingKind,
    cached_tx_head: Cell<usize>,
    cached_ctrl_tx_head: Cell<usize>,
    next_tx_id: u64,
    pool: usb4_proto::protocol::PacketPool,
    tx_completions: Arc<SlotEpochTracker>,
    handle: Option<JoinHandle<()>>,
}

impl ThreadedLink {
    pub fn spawn(mut backend: Box<dyn StreamTransport>, spin_us: u64) -> Result<Self> {
        let caps = backend.capabilities();
        let tx_wake = WakeChannel::new()?;
        let rx_wake = WakeChannel::new()?;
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
            tx_wake,
            rx_wake,
        });
        let r = rings.clone();
        let handle = thread::Builder::new()
            .name(format!("u4rd-link-{}", caps.peer))
            .spawn(move || {
                #[cfg(target_os = "linux")]
                // SAFETY: PR_SET_TIMERSLACK takes only scalar integer arguments and no pointers.
                unsafe {
                    libc::prctl(libc::PR_SET_TIMERSLACK, 1, 0, 0, 0);
                }
                if let Err(e) = worker_loop(&mut *backend, &r, spin_us) {
                    *r.cause.lock().unwrap() = Some(e);
                    r.error.store(true, Ordering::Release);
                    r.rx_wake.wake();
                }
                let _ = backend.shutdown();
            })?;
        Ok(Self {
            caps,
            mode: RingKind::Generic(rings),
            cached_tx_head: Cell::new(0),
            cached_ctrl_tx_head: Cell::new(0),
            next_tx_id: 1,
            pool: usb4_proto::protocol::PacketPool::new(RING_CAP),
            tx_completions: Arc::new(SlotEpochTracker::new(TX_RING_CAP * 2)),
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
        Self::spawn_stream_pinned(file, caps, spin_us, poll_ready, None)
    }

    pub fn with_receive_capacity(mut self, capacity: usize) -> Self {
        self.pool = usb4_proto::protocol::PacketPool::new(capacity.max(RING_CAP));
        self
    }

    /// Spawn a zero-copy stream worker pinned (best-effort) to `pin_core`.
    pub fn spawn_stream_pinned(
        file: std::fs::File,
        caps: LinkCapabilities,
        spin_us: u64,
        poll_ready: bool,
        pin_core: Option<usize>,
    ) -> Result<Self> {
        let rings = Self::alloc_direct_rings(RX_SLAB_BYTES)?;
        let r = rings.clone();
        let completions = Arc::new(SlotEpochTracker::new(TX_RING_CAP * 2));
        let worker_completions = completions.clone();
        let handle = thread::Builder::new()
            .name(format!("u4rd-link-{}", caps.peer))
            .spawn(move || {
                #[cfg(target_os = "linux")]
                // SAFETY: PR_SET_TIMERSLACK takes only scalar integer arguments and no pointers.
                unsafe {
                    libc::prctl(libc::PR_SET_TIMERSLACK, 1, 0, 0, 0);
                }
                if let Some(cpu) = pin_core {
                    crate::affinity::pin_current_thread(cpu);
                }
                if let Err(e) =
                    stream_worker_loop(&file, &r, &worker_completions, spin_us, poll_ready, false)
                {
                    *r.cause.lock().unwrap() = Some(e);
                    r.error.store(true, Ordering::Release);
                    r.rx_wake.wake();
                }
            })?;
        Ok(Self {
            caps,
            mode: RingKind::Direct(rings),
            cached_tx_head: Cell::new(0),
            cached_ctrl_tx_head: Cell::new(0),
            next_tx_id: 1,
            pool: usb4_proto::protocol::PacketPool::new(RING_CAP),
            tx_completions: completions,
            handle: Some(handle),
        })
    }

    /// Spawn a direct zero-copy worker over a tuned `TcpStream` (USB4-IP).
    ///
    /// On Linux with `use_uring = true` and `feature = "uring"`, uses `UringWorker`
    /// (`ReadFixed` slabs + `WriteFixed` control TX + `Writev` zero-copy MR scatter-gather),
    /// falling back cleanly to the `DirectRings` socket worker if `RLIMIT_MEMLOCK` or
    /// `io_uring` setup fails (`ENOMEM` / `ENOSYS` / `EPERM`). On macOS, promotes P-core QoS
    /// (`QOS_CLASS_USER_INTERACTIVE`) and runs `stream_worker_loop`.
    pub fn spawn_tcp_pinned(
        stream: std::net::TcpStream,
        caps: LinkCapabilities,
        spin_us: u64,
        use_uring: bool,
        sqpoll: bool,
        pin_core: Option<usize>,
    ) -> Result<Self> {
        Self::spawn_tcp_dual_pinned(stream, None, caps, spin_us, use_uring, sqpoll, pin_core)
    }

    /// Spawn a direct zero-copy worker over a tuned bulk `TcpStream` and optional paired
    /// express control `TcpStream` (USB4-IP), sharing a single OS thread so `ctrl_tx_slots`
    /// never head-of-line block behind bulk `SO_SNDBUF` queues.
    #[allow(clippy::too_many_arguments)]
    pub fn spawn_tcp_dual_pinned(
        stream: std::net::TcpStream,
        ctrl_stream: Option<std::net::TcpStream>,
        mut caps: LinkCapabilities,
        spin_us: u64,
        use_uring: bool,
        sqpoll: bool,
        pin_core: Option<usize>,
    ) -> Result<Self> {
        use std::os::fd::OwnedFd;
        caps.transport_kind = crate::TransportKind::Usb4Ip;
        caps.kernel_copies = true;
        caps.zero_copy_dma = false;
        stream.set_nonblocking(true)?;
        if let Some(ctrl) = ctrl_stream {
            ctrl.set_nonblocking(true)?;
            caps.fixed_buffers = false;
            caps.sqpoll = false;
            let bulk_file = std::fs::File::from(OwnedFd::from(stream));
            let ctrl_file = std::fs::File::from(OwnedFd::from(ctrl));
            return Self::spawn_tcp_dual_socket_worker(
                bulk_file, ctrl_file, caps, spin_us, pin_core,
            );
        }
        let file = std::fs::File::from(OwnedFd::from(stream));
        #[cfg(all(target_os = "linux", feature = "uring"))]
        if use_uring {
            let fallback_file = file.try_clone()?;
            match Self::spawn_uring_inner(file, caps, spin_us, sqpoll, pin_core, true) {
                Ok(link) => return Ok(link),
                Err(usb4_proto::Error::Io(ref err))
                    if matches!(
                        err.raw_os_error(),
                        Some(libc::ENOMEM | libc::ENOSYS | libc::EPERM)
                    ) =>
                {
                    eprintln!(
                        "usb4-rdma notice: io_uring USB4-IP worker unavailable ({err}); falling back to direct socket worker"
                    );
                    caps.fixed_buffers = false;
                    caps.sqpoll = false;
                    return Self::spawn_tcp_socket_worker(fallback_file, caps, spin_us, pin_core);
                }
                Err(err) => return Err(err),
            }
        }
        let _ = (use_uring, sqpoll);
        caps.fixed_buffers = false;
        caps.sqpoll = false;
        Self::spawn_tcp_socket_worker(file, caps, spin_us, pin_core)
    }

    fn spawn_tcp_dual_socket_worker(
        bulk_file: std::fs::File,
        ctrl_file: std::fs::File,
        caps: LinkCapabilities,
        spin_us: u64,
        pin_core: Option<usize>,
    ) -> Result<Self> {
        let rings = Self::alloc_direct_rings_with_ctrl(RX_SLAB_BYTES, Some(CTRL_RX_SLAB_BYTES))?;
        let r = rings.clone();
        let completions = Arc::new(SlotEpochTracker::new(TX_RING_CAP * 2));
        let worker_completions = completions.clone();
        let handle = thread::Builder::new()
            .name(format!("u4rd-tcp-{}", caps.peer))
            .spawn(move || {
                #[cfg(target_os = "linux")]
                // SAFETY: PR_SET_TIMERSLACK takes only scalar integer arguments and no pointers.
                unsafe {
                    libc::prctl(libc::PR_SET_TIMERSLACK, 1, 0, 0, 0);
                }
                if let Some(cpu) = pin_core {
                    crate::affinity::pin_current_thread(cpu);
                } else {
                    crate::affinity::promote_realtime_qos();
                }
                if let Err(e) =
                    dual_tcp_worker_loop(&bulk_file, &ctrl_file, &r, &worker_completions, spin_us)
                {
                    *r.cause.lock().unwrap() = Some(e);
                    r.error.store(true, Ordering::Release);
                    r.rx_wake.wake();
                }
            })?;
        Ok(Self {
            caps,
            mode: RingKind::Direct(rings),
            cached_tx_head: Cell::new(0),
            cached_ctrl_tx_head: Cell::new(0),
            next_tx_id: 1,
            pool: usb4_proto::protocol::PacketPool::new(RING_CAP),
            tx_completions: completions,
            handle: Some(handle),
        })
    }

    fn spawn_tcp_socket_worker(
        file: std::fs::File,
        caps: LinkCapabilities,
        spin_us: u64,
        pin_core: Option<usize>,
    ) -> Result<Self> {
        let rings = Self::alloc_direct_rings(RX_SLAB_BYTES)?;
        let r = rings.clone();
        let completions = Arc::new(SlotEpochTracker::new(TX_RING_CAP * 2));
        let worker_completions = completions.clone();
        let handle = thread::Builder::new()
            .name(format!("u4rd-tcp-{}", caps.peer))
            .spawn(move || {
                #[cfg(target_os = "linux")]
                // SAFETY: PR_SET_TIMERSLACK takes only scalar integer arguments and no pointers.
                unsafe {
                    libc::prctl(libc::PR_SET_TIMERSLACK, 1, 0, 0, 0);
                }
                if let Some(cpu) = pin_core {
                    crate::affinity::pin_current_thread(cpu);
                } else {
                    crate::affinity::promote_realtime_qos();
                }
                if let Err(e) =
                    stream_worker_loop(&file, &r, &worker_completions, spin_us, true, true)
                {
                    *r.cause.lock().unwrap() = Some(e);
                    r.error.store(true, Ordering::Release);
                    r.rx_wake.wake();
                }
            })?;
        Ok(Self {
            caps,
            mode: RingKind::Direct(rings),
            cached_tx_head: Cell::new(0),
            cached_ctrl_tx_head: Cell::new(0),
            next_tx_id: 1,
            pool: usb4_proto::protocol::PacketPool::new(RING_CAP),
            tx_completions: completions,
            handle: Some(handle),
        })
    }

    /// Spawn a zero-copy `io_uring` worker directly over an opened stream descriptor.
    ///
    /// Keeps express control TX ahead of bulk TX, submits zero-copy UMA MR payloads via
    /// scatter-gather `Writev` (`TxBufferRef` held until the write CQE retires), and reads
    /// directly into registered `rx_slabs` via `ReadFixed` without an intermediate payload copy.
    #[cfg(all(target_os = "linux", feature = "uring"))]
    pub fn spawn_uring_pinned(
        file: std::fs::File,
        caps: LinkCapabilities,
        spin_us: u64,
        sqpoll: bool,
        pin_core: Option<usize>,
    ) -> Result<Self> {
        Self::spawn_uring_inner(file, caps, spin_us, sqpoll, pin_core, false)
    }

    #[cfg(all(target_os = "linux", feature = "uring"))]
    fn spawn_uring_inner(
        file: std::fs::File,
        mut caps: LinkCapabilities,
        spin_us: u64,
        sqpoll: bool,
        pin_core: Option<usize>,
        is_tcp: bool,
    ) -> Result<Self> {
        use std::os::fd::AsRawFd;
        // SAFETY: FD remains owned; fcntl updates its file-status flags.
        let flags = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GETFL) };
        if flags < 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        // SAFETY: live FD and validated existing flags.
        if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        caps.fixed_buffers = true;
        caps.sqpoll = sqpoll;
        let rings = Self::alloc_direct_rings(URING_RX_SLAB_BYTES)?;
        let (init_tx, init_rx) = std::sync::mpsc::sync_channel::<Result<()>>(1);
        let r = rings.clone();
        let handle = thread::Builder::new()
            .name(format!("u4rd-uring-{}", caps.peer))
            .spawn(move || {
                // SAFETY: PR_SET_TIMERSLACK takes only scalar integer arguments and no pointers.
                unsafe {
                    libc::prctl(libc::PR_SET_TIMERSLACK, 1, 0, 0, 0);
                }
                if let Some(cpu) = pin_core {
                    crate::affinity::pin_current_thread(cpu);
                }
                let mut state =
                    match uring_worker::UringWorker::new(file, r.clone(), sqpoll, is_tcp) {
                        Ok(s) => {
                            let _ = init_tx.send(Ok(()));
                            s
                        }
                        Err(e) => {
                            let _ = init_tx.send(Err(e));
                            return;
                        }
                    };
                if let Err(e) = state.run(spin_us) {
                    *r.cause.lock().unwrap() = Some(e);
                    r.error.store(true, Ordering::Release);
                    r.rx_wake.wake();
                }
                state.shutdown();
            })?;
        match init_rx.recv() {
            Ok(Ok(())) => Ok(Self {
                caps,
                mode: RingKind::Direct(rings),
                cached_tx_head: Cell::new(0),
                cached_ctrl_tx_head: Cell::new(0),
                next_tx_id: 1,
                pool: usb4_proto::protocol::PacketPool::new(RING_CAP),
                tx_completions: Arc::new(SlotEpochTracker::new(TX_RING_CAP * 2)),
                handle: Some(handle),
            }),
            Ok(Err(e)) => {
                let _ = handle.join();
                Err(e)
            }
            Err(_) => {
                let _ = handle.join();
                Err(usb4_proto::Error::Disconnected)
            }
        }
    }

    fn alloc_direct_rings(rx_slab_bytes: usize) -> Result<Arc<DirectRings>> {
        Self::alloc_direct_rings_with_ctrl(rx_slab_bytes, None)
    }

    fn alloc_direct_rings_with_ctrl(
        rx_slab_bytes: usize,
        ctrl_slab_bytes: Option<usize>,
    ) -> Result<Arc<DirectRings>> {
        let tx_wake = WakeChannel::new()?;
        let rx_wake = WakeChannel::new()?;
        let ctrl_tx_slots: Vec<UnsafeCell<CtrlTxSlot>> = (0..CTRL_RING_CAP)
            .map(|_| UnsafeCell::new(CtrlTxSlot::new()))
            .collect();
        let tx_slots: Vec<UnsafeCell<DirectTxSlot>> = (0..TX_RING_CAP)
            .map(|_| UnsafeCell::new(DirectTxSlot::new()))
            .collect();
        let ctrl_rx_slots: Vec<UnsafeCell<DirectRxSlot>> = (0..CTRL_RING_CAP)
            .map(|_| UnsafeCell::new(DirectRxSlot::new()))
            .collect();
        let rx_slots: Vec<UnsafeCell<DirectRxSlot>> = (0..RING_CAP)
            .map(|_| UnsafeCell::new(DirectRxSlot::new()))
            .collect();
        let extra = if ctrl_slab_bytes.is_some() {
            CTRL_RX_SLAB_COUNT
        } else {
            0
        };
        let mut rx_slabs: Vec<Box<[UnsafeCell<u8>]>> = Vec::with_capacity(RX_SLAB_COUNT + extra);
        for _ in 0..RX_SLAB_COUNT {
            rx_slabs.push(
                (0..rx_slab_bytes)
                    .map(|_| UnsafeCell::new(0u8))
                    .collect::<Vec<_>>()
                    .into_boxed_slice(),
            );
        }
        if let Some(cbytes) = ctrl_slab_bytes {
            for _ in 0..CTRL_RX_SLAB_COUNT {
                rx_slabs.push(
                    (0..cbytes)
                        .map(|_| UnsafeCell::new(0u8))
                        .collect::<Vec<_>>()
                        .into_boxed_slice(),
                );
            }
        }
        let slab_live: Box<[AlignedIndex]> = (0..RX_SLAB_COUNT + extra)
            .map(|_| AlignedIndex::new(0))
            .collect();
        Ok(Arc::new(DirectRings {
            ctrl_tx_head: AlignedIndex::new(0),
            ctrl_tx_tail: AlignedIndex::new(0),
            ctrl_tx_slots: ctrl_tx_slots.into_boxed_slice(),
            tx_head: AlignedIndex::new(0),
            tx_tail: AlignedIndex::new(0),
            tx_slots: tx_slots.into_boxed_slice(),
            ctrl_rx_head: AlignedIndex::new(0),
            ctrl_rx_tail: AlignedIndex::new(0),
            ctrl_rx_slots: ctrl_rx_slots.into_boxed_slice(),
            rx_head: AlignedIndex::new(0),
            rx_tail: AlignedIndex::new(0),
            rx_slots: rx_slots.into_boxed_slice(),
            rx_slabs: rx_slabs.into_boxed_slice(),
            slab_live,
            tx_completed_bytes: AtomicU64::new(0),
            worker_sleeping: AtomicBool::new(false),
            service_sleeping: AtomicBool::new(false),
            stop: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            error: AtomicBool::new(false),
            cause: Mutex::new(None),
            tx_wake,
            rx_wake,
        }))
    }
}

impl Drop for ThreadedLink {
    fn drop(&mut self) {
        let _ = self.shutdown();
    }
}

impl ThreadedLink {
    fn can_submit_with_limit(&self, limit: usize) -> bool {
        let (error, tx_head, tx_tail) = match &self.mode {
            RingKind::Generic(r) => (&r.error, &r.tx_head, &r.tx_tail),
            RingKind::Direct(r) => (&r.error, &r.tx_head, &r.tx_tail),
        };
        if error.load(Ordering::Acquire) {
            return false;
        }
        let t = tx_tail.val.load(Ordering::Relaxed);
        if t.wrapping_sub(self.cached_tx_head.get()) < limit {
            return true;
        }
        let h = tx_head.val.load(Ordering::Acquire);
        self.cached_tx_head.set(h);
        t.wrapping_sub(h) < limit
    }

    fn can_submit_ctrl(&self) -> bool {
        match &self.mode {
            RingKind::Generic(_) => self.can_submit_with_limit(RING_CAP),
            RingKind::Direct(r) => {
                if r.error.load(Ordering::Acquire) {
                    return false;
                }
                let t = r.ctrl_tx_tail.val.load(Ordering::Relaxed);
                if t.wrapping_sub(self.cached_ctrl_tx_head.get()) < CTRL_RING_CAP {
                    return true;
                }
                let h = r.ctrl_tx_head.val.load(Ordering::Acquire);
                self.cached_ctrl_tx_head.set(h);
                t.wrapping_sub(h) < CTRL_RING_CAP
            }
        }
    }
}
