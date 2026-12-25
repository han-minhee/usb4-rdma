use crate::memory::TxBufferRef;
use crate::os::WakeChannel;
use std::{
    cell::UnsafeCell,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize},
    },
};
use usb4_proto::{
    Error,
    protocol::{CHUNK, EAGER_INLINE_MAX, FrameHeader, HEADER, Kind, MAX_FRAME},
};

pub(super) const RING_CAP: usize = 128;

pub(super) const TX_RING_CAP: usize = 32;

pub(super) const CTRL_RING_CAP: usize = 32;

pub(super) const BULK_MAX_QUEUED: usize = 16;

pub(super) const BULK_WRITEV_FRAMES: usize = 8;

pub(super) const TX_WRITEV_IOVS: usize = 16;

pub(super) const RX_SLAB_COUNT: usize = 4;

pub(super) const RX_SLAB_BYTES: usize = MAX_FRAME * 8;

pub(super) const CTRL_RX_SLAB_COUNT: usize = 2;

pub(super) const CTRL_RX_SLAB_BYTES: usize = MAX_FRAME * 2;

pub(super) const MAX_RX_SLABS: usize = RX_SLAB_COUNT + CTRL_RX_SLAB_COUNT;

#[cfg(all(target_os = "linux", feature = "uring"))]
// 4 x 4*MAX_FRAME = ~1.05 MiB per link, keeping 4 registered links under an 8 MiB RLIMIT_MEMLOCK.
pub(super) const URING_RX_SLAB_BYTES: usize = MAX_FRAME * 4;

#[repr(C, align(64))]
pub(super) struct AlignedIndex {
    pub(super) val: AtomicUsize,
    pub(super) _pad: [u8; 64 - std::mem::size_of::<AtomicUsize>()],
}

impl AlignedIndex {
    pub(super) const fn new(v: usize) -> Self {
        Self {
            val: AtomicUsize::new(v),
            _pad: [0; 64 - std::mem::size_of::<AtomicUsize>()],
        }
    }
}

pub(super) struct TxSlot {
    pub(super) id: u64,
    pub(super) header: FrameHeader,
    pub(super) len: usize,
    pub(super) payload: Box<[u8]>,
}

impl TxSlot {
    pub(super) fn new() -> Self {
        Self {
            id: 0,
            header: FrameHeader::control(Kind::Ping, 0, 0, 0),
            len: 0,
            payload: vec![0u8; CHUNK].into_boxed_slice(),
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum RxKind {
    Frame,
    Sent,
    Closed,
}

pub(super) struct RxSlot {
    pub(super) id: u64,
    pub(super) kind: RxKind,
    pub(super) header: FrameHeader,
    pub(super) len: usize,
    pub(super) payload: Box<[u8]>,
}

impl RxSlot {
    pub(super) fn new() -> Self {
        Self {
            id: 0,
            kind: RxKind::Frame,
            header: FrameHeader::control(Kind::Ping, 0, 0, 0),
            len: 0,
            payload: vec![0u8; CHUNK].into_boxed_slice(),
        }
    }
}

pub(super) struct SharedRings {
    pub(super) tx_head: AlignedIndex,
    pub(super) tx_tail: AlignedIndex,
    pub(super) tx_slots: Box<[UnsafeCell<TxSlot>]>,
    pub(super) rx_head: AlignedIndex,
    pub(super) rx_tail: AlignedIndex,
    pub(super) rx_slots: Box<[UnsafeCell<RxSlot>]>,
    pub(super) worker_sleeping: AtomicBool,
    pub(super) service_sleeping: AtomicBool,
    pub(super) stop: AtomicBool,
    pub(super) error: AtomicBool,
    pub(super) cause: Mutex<Option<Error>>,
    pub(super) tx_wake: WakeChannel,
    pub(super) rx_wake: WakeChannel,
}

// SAFETY: SPSC protocol guarantees tx_slots are written only by the producer (Service)
// and read only by the consumer (Worker), and rx_slots vice versa, synchronized via
// Release/Acquire index updates; atomic flags and WakeChannels are thread-safe.
unsafe impl Sync for SharedRings {}

pub(super) enum RingKind {
    Generic(Arc<SharedRings>),
    Direct(Arc<DirectRings>),
}

pub(super) struct CtrlTxSlot {
    pub(super) header: FrameHeader,
    pub(super) payload_len: usize,
    pub(super) start: usize,
    pub(super) wire_len: usize,
    pub(super) written: usize,
    pub(super) frame: Box<[u8]>,
}

impl CtrlTxSlot {
    pub(super) fn new() -> Self {
        Self {
            header: FrameHeader::control(Kind::Ping, 0, 0, 0),
            payload_len: 0,
            start: 0,
            wire_len: 0,
            written: 0,
            frame: vec![0u8; HEADER + EAGER_INLINE_MAX].into_boxed_slice(),
        }
    }
}

pub(super) struct DirectTxSlot {
    pub(super) header: FrameHeader,
    pub(super) payload_len: usize,
    pub(super) start: usize,
    pub(super) hdr_len: usize,
    pub(super) wire_len: usize,
    pub(super) written: usize,
    pub(super) ext: Option<TxBufferRef>,
    pub(super) frame: Box<[u8]>,
}

impl DirectTxSlot {
    pub(super) fn new() -> Self {
        Self {
            header: FrameHeader::control(Kind::Ping, 0, 0, 0),
            payload_len: 0,
            start: 0,
            hdr_len: 0,
            wire_len: 0,
            written: 0,
            ext: None,
            frame: vec![0u8; MAX_FRAME].into_boxed_slice(),
        }
    }
}

pub(super) struct DirectRxSlot {
    pub(super) kind: RxKind,
    pub(super) slab: usize,
    pub(super) start: usize,
    pub(super) len: usize,
    pub(super) header: FrameHeader,
}

impl DirectRxSlot {
    pub(super) fn new() -> Self {
        Self {
            kind: RxKind::Frame,
            slab: 0,
            start: 0,
            len: 0,
            header: FrameHeader::control(Kind::Ping, 0, 0, 0),
        }
    }
}

pub(super) struct DirectRings {
    pub(super) ctrl_tx_head: AlignedIndex,
    pub(super) ctrl_tx_tail: AlignedIndex,
    pub(super) ctrl_tx_slots: Box<[UnsafeCell<CtrlTxSlot>]>,
    pub(super) tx_head: AlignedIndex,
    pub(super) tx_tail: AlignedIndex,
    pub(super) tx_slots: Box<[UnsafeCell<DirectTxSlot>]>,
    pub(super) ctrl_rx_head: AlignedIndex,
    pub(super) ctrl_rx_tail: AlignedIndex,
    pub(super) ctrl_rx_slots: Box<[UnsafeCell<DirectRxSlot>]>,
    pub(super) rx_head: AlignedIndex,
    pub(super) rx_tail: AlignedIndex,
    pub(super) rx_slots: Box<[UnsafeCell<DirectRxSlot>]>,
    pub(super) rx_slabs: Box<[Box<[UnsafeCell<u8>]>]>,
    pub(super) slab_live: Box<[AlignedIndex]>,
    pub(super) tx_completed_bytes: AtomicU64,
    pub(super) worker_sleeping: AtomicBool,
    pub(super) service_sleeping: AtomicBool,
    pub(super) stop: AtomicBool,
    pub(super) closed: AtomicBool,
    pub(super) error: AtomicBool,
    pub(super) cause: Mutex<Option<Error>>,
    pub(super) tx_wake: WakeChannel,
    pub(super) rx_wake: WakeChannel,
}

// SAFETY: ctrl_tx_slots and tx_slots are written strictly by Service between tail and head
// and read by Worker up to completion (dropping any TxBufferRef only after writev finishes);
// ctrl_rx_slots and rx_slots are written strictly by Worker between tail and head before
// Release and read by Service before advancing head with Release; rx_slabs disjoint byte
// regions ([0..prev_end] read-only for live frames, [end..] writable by Worker) are
// synchronized by slab_live refcounts and Release/Acquire indices.
unsafe impl Sync for DirectRings {}
