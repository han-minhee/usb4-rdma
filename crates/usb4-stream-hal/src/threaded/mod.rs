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

mod rings;
#[allow(unused_imports)]
use rings::*;
mod worker;
#[allow(unused_imports)]
use worker::*;
mod transport;
#[allow(unused_imports)]
use transport::*;
#[cfg(test)]
mod tests;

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
        let tx_wake = WakeChannel::new()?;
        let rx_wake = WakeChannel::new()?;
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
            closed: AtomicBool::new(false),
            error: AtomicBool::new(false),
            cause: Mutex::new(None),
            tx_wake,
            rx_wake,
        });
        let r = rings.clone();
        let handle = thread::Builder::new()
            .name(format!("u4rd-link-{}", caps.peer))
            .spawn(move || {
                if let Some(cpu) = pin_core {
                    crate::affinity::pin_current_thread(cpu);
                }
                if let Err(e) = stream_worker_loop(&file, &r, spin_us, poll_ready) {
                    *r.cause.lock().unwrap() = Some(e);
                    r.error.store(true, Ordering::Release);
                    r.rx_wake.wake();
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
}
