use crate::memory::{INLINE_DECODE_MAX, TxBufferRef};
use crate::os::WakeChannel;
use std::{
    cell::UnsafeCell,
    mem::MaybeUninit,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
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

/// Cache-line-aligned monotonic 64-bit sequence token.
///
/// Producer and consumer indices live on separate cache lines to avoid false sharing.
#[repr(C, align(64))]
pub(super) struct AlignedSeq {
    pub(super) seq: AtomicU64,
    pub(super) _pad: [u8; 56],
}

impl AlignedSeq {
    pub(super) const fn new(v: u64) -> Self {
        Self {
            seq: AtomicU64::new(v),
            _pad: [0; 56],
        }
    }
}

/// Compact submission metadata carried by the proxy ring.
#[cfg_attr(not(test), allow(dead_code))]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct ProxyDescriptor {
    pub(super) id: u64,
    pub(super) length: usize,
    pub(super) inline_decode: bool,
}

#[cfg_attr(not(test), allow(dead_code))]
impl ProxyDescriptor {
    #[inline]
    pub(super) fn new(id: u64, length: usize) -> Self {
        Self {
            id,
            length,
            inline_decode: length <= INLINE_DECODE_MAX,
        }
    }
}

/// Bounded, pre-allocated lock-free SPSC proxy submission ring.
///
/// Indices are monotonic 64-bit sequence tokens (`AtomicU64`). A batch enqueue
/// publishes all slots and advances the doorbell in one `Release` store, avoiding
/// wrap ambiguity and multiple wakeups per batch. Single-producer / single-consumer
/// exclusivity is enforced by Rust's type system via [`split`](Self::split) or
/// [`new_spsc`](Self::new_spsc), so no unsafe `&self` aliasing is possible.
pub(super) struct PerseusProxyRing<T: Copy> {
    write_seq: AlignedSeq,
    read_seq: AlignedSeq,
    doorbell_seq: AlignedSeq,
    slots: Box<[UnsafeCell<MaybeUninit<T>>]>,
    cap: usize,
}

// SAFETY: `PerseusProxyRing<T>` itself exposes mutation only via `&mut self` or
// unique `ProxyProducer`/`ProxyConsumer` split handles. Those handles enforce
// SPSC exclusivity: only the producer writes `slots[w & mask]` before publishing
// `doorbell_seq` with Release, and only the consumer reads slots below `doorbell_seq`
// (Acquire) before releasing `read_seq`.
unsafe impl<T: Copy + Send> Sync for PerseusProxyRing<T> {}
// SAFETY: Owning the ring uniquely allows moving it across threads when `T: Send`.
unsafe impl<T: Copy + Send> Send for PerseusProxyRing<T> {}

/// Unique producer half borrowed from a [`PerseusProxyRing`].
pub(super) struct ProxyProducer<'a, T: Copy> {
    ring: &'a PerseusProxyRing<T>,
}

/// Unique consumer half borrowed from a [`PerseusProxyRing`].
pub(super) struct ProxyConsumer<'a, T: Copy> {
    ring: &'a PerseusProxyRing<T>,
}

/// Owned cross-thread SPSC producer handle.
pub(super) struct ArcProxyProducer<T: Copy> {
    ring: Arc<PerseusProxyRing<T>>,
}

/// Owned cross-thread SPSC consumer handle.
pub(super) struct ArcProxyConsumer<T: Copy> {
    ring: Arc<PerseusProxyRing<T>>,
}

// SAFETY: Each split handle is non-Clone and uniquely represents one side of the SPSC ring.
unsafe impl<T: Copy + Send> Send for ProxyProducer<'_, T> {}
// SAFETY: Each split handle is non-Clone and uniquely represents one side of the SPSC ring.
unsafe impl<T: Copy + Send> Send for ProxyConsumer<'_, T> {}
// SAFETY: Each owned handle is non-Clone and uniquely represents one side of the SPSC ring.
unsafe impl<T: Copy + Send> Send for ArcProxyProducer<T> {}
// SAFETY: Each owned handle is non-Clone and uniquely represents one side of the SPSC ring.
unsafe impl<T: Copy + Send> Send for ArcProxyConsumer<T> {}

#[allow(dead_code)]
impl<T: Copy> PerseusProxyRing<T> {
    pub(super) fn new(cap: usize) -> Self {
        assert!(
            cap > 0 && cap.is_power_of_two(),
            "proxy cap must be power of two"
        );
        let slots = (0..cap)
            .map(|_| UnsafeCell::new(MaybeUninit::<T>::uninit()))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            write_seq: AlignedSeq::new(0),
            read_seq: AlignedSeq::new(0),
            doorbell_seq: AlignedSeq::new(0),
            slots,
            cap,
        }
    }

    pub(super) fn new_spsc(cap: usize) -> (ArcProxyProducer<T>, ArcProxyConsumer<T>) {
        let ring = Arc::new(Self::new(cap));
        (
            ArcProxyProducer { ring: ring.clone() },
            ArcProxyConsumer { ring },
        )
    }

    /// Splits exclusive access into one non-Clone producer and one non-Clone consumer.
    pub(super) fn split(&mut self) -> (ProxyProducer<'_, T>, ProxyConsumer<'_, T>) {
        (ProxyProducer { ring: self }, ProxyConsumer { ring: self })
    }

    #[inline]
    pub(super) fn capacity(&self) -> usize {
        self.cap
    }

    #[inline]
    pub(super) fn doorbell_seq(&self) -> u64 {
        self.doorbell_seq.seq.load(Ordering::Acquire)
    }

    #[inline]
    pub(super) fn producer_seq(&self) -> u64 {
        self.write_seq.seq.load(Ordering::Relaxed)
    }

    #[inline]
    pub(super) fn consumer_seq(&self) -> u64 {
        self.read_seq.seq.load(Ordering::Acquire)
    }

    #[inline]
    pub(super) fn len(&self) -> usize {
        let r = self.read_seq.seq.load(Ordering::Acquire);
        let d = self.doorbell_seq.seq.load(Ordering::Acquire);
        d.wrapping_sub(r) as usize
    }

    #[inline]
    pub(super) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub(super) fn is_full(&self) -> bool {
        let w = self.write_seq.seq.load(Ordering::Relaxed);
        let r = self.read_seq.seq.load(Ordering::Acquire);
        w.wrapping_sub(r) >= self.cap as u64
    }

    #[inline]
    pub(super) fn try_enqueue(&mut self, value: T) -> bool {
        self.try_enqueue_inner(value)
    }

    pub(super) fn enqueue_batch(&mut self, values: &[T]) -> usize {
        self.enqueue_batch_inner(values)
    }

    #[inline]
    pub(super) fn try_dequeue(&mut self) -> Option<T> {
        self.try_dequeue_inner()
    }

    pub(super) fn dequeue_batch(&mut self, max: usize, out: &mut [T]) -> usize {
        self.dequeue_batch_inner(max, out)
    }

    /// Private SPSC producer step; callers MUST hold unique producer authority.
    #[inline]
    fn try_enqueue_inner(&self, value: T) -> bool {
        let w = self.write_seq.seq.load(Ordering::Relaxed);
        let r = self.read_seq.seq.load(Ordering::Acquire);
        if w.wrapping_sub(r) >= self.cap as u64 {
            return false;
        }
        let idx = (w as usize) & (self.cap - 1);
        // SAFETY: unique producer authority guarantees exclusive access to `slots[idx]`
        // between `read_seq` and `write_seq`; consumer cannot read until the Release
        // doorbell store below publishes `next`.
        unsafe {
            (*self.slots[idx].get()).write(value);
        }
        let next = w.wrapping_add(1);
        self.write_seq.seq.store(next, Ordering::Relaxed);
        self.doorbell_seq.seq.store(next, Ordering::Release);
        true
    }

    /// Private SPSC batch producer step; callers MUST hold unique producer authority.
    fn enqueue_batch_inner(&self, values: &[T]) -> usize {
        if values.is_empty() {
            return 0;
        }
        let w = self.write_seq.seq.load(Ordering::Relaxed);
        let r = self.read_seq.seq.load(Ordering::Acquire);
        let used = w.wrapping_sub(r) as usize;
        let avail = self.cap.saturating_sub(used);
        let count = values.len().min(avail);
        if count == 0 {
            return 0;
        }
        for (i, value) in values[..count].iter().enumerate() {
            let idx = (w.wrapping_add(i as u64) as usize) & (self.cap - 1);
            // SAFETY: unique producer authority exclusively owns these free slots;
            // the consumer only reads indices below the doorbell published after this loop.
            unsafe {
                (*self.slots[idx].get()).write(*value);
            }
        }
        let next = w.wrapping_add(count as u64);
        self.write_seq.seq.store(next, Ordering::Relaxed);
        self.doorbell_seq.seq.store(next, Ordering::Release);
        count
    }

    /// Private SPSC consumer step; callers MUST hold unique consumer authority.
    #[inline]
    fn try_dequeue_inner(&self) -> Option<T> {
        let r = self.read_seq.seq.load(Ordering::Relaxed);
        let d = self.doorbell_seq.seq.load(Ordering::Acquire);
        if r == d {
            return None;
        }
        let idx = (r as usize) & (self.cap - 1);
        // SAFETY: `r < doorbell` Acquire guarantees the producer initialized this slot
        // before publishing; the slot stays live until we release `read_seq` below.
        let value = unsafe { (*self.slots[idx].get()).assume_init() };
        self.read_seq
            .seq
            .store(r.wrapping_add(1), Ordering::Release);
        Some(value)
    }

    /// Private SPSC batch consumer step; callers MUST hold unique consumer authority.
    fn dequeue_batch_inner(&self, max: usize, out: &mut [T]) -> usize {
        let r = self.read_seq.seq.load(Ordering::Relaxed);
        let d = self.doorbell_seq.seq.load(Ordering::Acquire);
        let avail = d.wrapping_sub(r) as usize;
        let count = avail.min(max).min(out.len());
        if count == 0 {
            return 0;
        }
        for (i, slot) in out[..count].iter_mut().enumerate() {
            let idx = (r.wrapping_add(i as u64) as usize) & (self.cap - 1);
            // SAFETY: every index in `r..d` was initialized by the producer before the
            // Acquire load of `doorbell_seq`; `T: Copy` allows bitwise reuse while the
            // Release store below keeps producer from overwriting until we finish.
            *slot = unsafe { (*self.slots[idx].get()).assume_init() };
        }
        self.read_seq
            .seq
            .store(r.wrapping_add(count as u64), Ordering::Release);
        count
    }
}

#[allow(dead_code)]
impl<T: Copy> ProxyProducer<'_, T> {
    #[inline]
    pub(super) fn try_enqueue(&mut self, value: T) -> bool {
        self.ring.try_enqueue_inner(value)
    }

    pub(super) fn enqueue_batch(&mut self, values: &[T]) -> usize {
        self.ring.enqueue_batch_inner(values)
    }

    #[inline]
    pub(super) fn doorbell_seq(&self) -> u64 {
        self.ring.doorbell_seq()
    }
}

#[allow(dead_code)]
impl<T: Copy> ProxyConsumer<'_, T> {
    #[inline]
    pub(super) fn try_dequeue(&mut self) -> Option<T> {
        self.ring.try_dequeue_inner()
    }

    pub(super) fn dequeue_batch(&mut self, max: usize, out: &mut [T]) -> usize {
        self.ring.dequeue_batch_inner(max, out)
    }
}

#[allow(dead_code)]
impl<T: Copy> ArcProxyProducer<T> {
    #[inline]
    pub(super) fn try_enqueue(&mut self, value: T) -> bool {
        self.ring.try_enqueue_inner(value)
    }

    pub(super) fn enqueue_batch(&mut self, values: &[T]) -> usize {
        self.ring.enqueue_batch_inner(values)
    }

    #[inline]
    pub(super) fn doorbell_seq(&self) -> u64 {
        self.ring.doorbell_seq()
    }

    #[inline]
    pub(super) fn is_empty(&self) -> bool {
        self.ring.is_empty()
    }
}

#[allow(dead_code)]
impl<T: Copy> ArcProxyConsumer<T> {
    #[inline]
    pub(super) fn try_dequeue(&mut self) -> Option<T> {
        self.ring.try_dequeue_inner()
    }

    pub(super) fn dequeue_batch(&mut self, max: usize, out: &mut [T]) -> usize {
        self.ring.dequeue_batch_inner(max, out)
    }

    #[inline]
    pub(super) fn doorbell_seq(&self) -> u64 {
        self.ring.doorbell_seq()
    }

    #[inline]
    pub(super) fn is_empty(&self) -> bool {
        self.ring.is_empty()
    }
}

/// Whether a decode vector length can skip scatter-gather descriptor indirection.
#[inline]
pub(super) const fn decode_is_inline(len: usize) -> bool {
    len <= INLINE_DECODE_MAX
}

/// Cache-line-aligned monotonic slot-epoch completion flag.
///
/// Mirrors the RDMA-write-with-immediate pattern: the producer claims an empty
/// slot (`STATE_EMPTY -> STATE_WRITING`), writes payload metadata and exact
/// wrapping sequence token, then publishes `STATE_READY` with `Release`.
/// Consumers validate `STATE_READY` before and after reading metadata (seqlock
/// bracket) so torn reads are impossible.
#[repr(C, align(64))]
pub(super) struct CompletionSlot {
    pub(super) state: AtomicU64,
    pub(super) epoch: AtomicU64,
    pub(super) wr_id: AtomicU64,
    pub(super) bytes: AtomicU64,
    pub(super) imm: AtomicU64,
    pub(super) _pad: [u8; 24],
}

const SLOT_EMPTY: u64 = 0;
#[cfg(test)]
const SLOT_WRITING: u64 = 1;
const SLOT_READY: u64 = 2;

/// Payload metadata carried by one completion slot.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct CompletionRecord {
    pub(super) epoch: u64,
    pub(super) wr_id: u64,
    pub(super) bytes: u64,
    pub(super) imm: u64,
}

impl CompletionRecord {
    #[inline]
    pub(super) const fn new(wr_id: u64, bytes: u64, imm: u64) -> Self {
        Self {
            epoch: 0,
            wr_id,
            bytes,
            imm,
        }
    }
}

impl CompletionSlot {
    pub(super) const fn new() -> Self {
        Self {
            state: AtomicU64::new(SLOT_EMPTY),
            epoch: AtomicU64::new(0),
            wr_id: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
            imm: AtomicU64::new(0),
            _pad: [0; 24],
        }
    }

    /// Writes metadata into a slot already owned by this producer and publishes
    /// `SLOT_READY` with `Release` so consumers cannot observe partial metadata.
    #[inline]
    fn publish_reserved(&self, epoch: u64, record: CompletionRecord) {
        self.epoch.store(epoch, Ordering::Relaxed);
        self.wr_id.store(record.wr_id, Ordering::Relaxed);
        self.bytes.store(record.bytes, Ordering::Relaxed);
        self.imm.store(record.imm, Ordering::Relaxed);
        self.state.store(SLOT_READY, Ordering::Release);
    }

    /// Claims an empty slot, writes metadata, and publishes `SLOT_READY` with
    /// `Release`. Returns `false` if the slot is occupied or already being written.
    #[cfg(test)]
    #[inline]
    pub(super) fn try_publish(&self, epoch: u64, record: CompletionRecord) -> bool {
        if self
            .state
            .compare_exchange(
                SLOT_EMPTY,
                SLOT_WRITING,
                Ordering::AcqRel,
                Ordering::Relaxed,
            )
            .is_err()
        {
            return false;
        }
        self.publish_reserved(epoch, record);
        true
    }

    /// Overwrites metadata with a writing-state bracket (for single-slot tests).
    #[cfg(test)]
    #[inline]
    pub(super) fn publish(&self, epoch: u64, record: CompletionRecord) {
        self.state.store(SLOT_WRITING, Ordering::Release);
        self.publish_reserved(epoch, record);
    }

    /// Returns metadata only if the slot stays `SLOT_READY` with matching `expected_epoch`
    /// across the entire read (preventing torn reads during concurrent reuse).
    #[inline]
    pub(super) fn try_complete(&self, expected_epoch: u64) -> Option<CompletionRecord> {
        if self.state.load(Ordering::Acquire) != SLOT_READY {
            return None;
        }
        let epoch = self.epoch.load(Ordering::Relaxed);
        let wr_id = self.wr_id.load(Ordering::Relaxed);
        let bytes = self.bytes.load(Ordering::Relaxed);
        let imm = self.imm.load(Ordering::Relaxed);
        std::sync::atomic::fence(Ordering::Acquire);
        if self.state.load(Ordering::Acquire) != SLOT_READY || epoch != expected_epoch {
            return None;
        }
        Some(CompletionRecord {
            epoch,
            wr_id,
            bytes,
            imm,
        })
    }

    #[inline]
    pub(super) fn clear(&self) {
        self.state.store(SLOT_EMPTY, Ordering::Release);
    }
}

/// Producer-owned epoch cursor isolated on its own cache line so consumer
/// polling never invalidates producer publication state.
#[repr(C, align(64))]
struct ProducerEpoch {
    seq: AtomicU64,
    _pad: [u8; 56],
}

impl ProducerEpoch {
    const fn new(v: u64) -> Self {
        Self {
            seq: AtomicU64::new(v),
            _pad: [0; 56],
        }
    }
}

/// Consumer-owned drain state (expected epoch + serialization lock) isolated on
/// its own cache line so empty polls never bounce a producer-owned line.
#[repr(C, align(64))]
struct ConsumerEpoch {
    seq: AtomicU64,
    drain_lock: AtomicBool,
    _pad: [u8; 55],
}

impl ConsumerEpoch {
    const fn new(v: u64) -> Self {
        Self {
            seq: AtomicU64::new(v),
            drain_lock: AtomicBool::new(false),
            _pad: [0; 55],
        }
    }
}

/// Pre-allocated ring of monotonic slot-epoch completion flags supporting
/// out-of-order arrival and race-free contiguous prefix draining.
///
/// Slots are indexed by plain wrapping `u64` sequence numbers (starting at `0`),
/// so `2^64` divides evenly by every power-of-two capacity with zero wrap phase
/// shift across `u64::MAX -> 0`.
pub(super) struct SlotEpochTracker {
    slots: Box<[CompletionSlot]>,
    mask: usize,
    next_epoch: ProducerEpoch,
    expected_epoch: ConsumerEpoch,
}

impl SlotEpochTracker {
    pub(super) fn new(cap: usize) -> Self {
        assert!(
            cap > 0 && cap.is_power_of_two(),
            "epoch cap must be power of two"
        );
        let slots = (0..cap)
            .map(|_| CompletionSlot::new())
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            slots,
            mask: cap - 1,
            next_epoch: ProducerEpoch::new(0),
            expected_epoch: ConsumerEpoch::new(0),
        }
    }

    #[inline]
    fn slot(&self, epoch: u64) -> &CompletionSlot {
        let idx = (epoch as usize) & self.mask;
        &self.slots[idx]
    }

    /// Reserves the next monotonic wrapping sequence token if the bounded window has room.
    #[cfg(test)]
    #[inline]
    pub(super) fn reserve_epoch(&self) -> Option<u64> {
        let cap = self.slots.len() as u64;
        loop {
            let cur = self.next_epoch.seq.load(Ordering::Relaxed);
            let expected = self.expected_epoch.seq.load(Ordering::Acquire);
            if cur.wrapping_sub(expected) >= cap {
                return None;
            }
            let next = cur.wrapping_add(1);
            if self
                .next_epoch
                .seq
                .compare_exchange_weak(cur, next, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
            {
                return Some(cur);
            }
        }
    }

    /// Publishes metadata for `epoch` within `[expected, expected + cap)`.
    /// Returns `false` if outside the unconsumed window or if the slot is already
    /// occupied/writing, preventing duplicates and overwrites.
    #[cfg(test)]
    #[inline]
    pub(super) fn publish(&self, epoch: u64, record: CompletionRecord) -> bool {
        let expected = self.expected_epoch.seq.load(Ordering::Acquire);
        if epoch.wrapping_sub(expected) >= self.slots.len() as u64 {
            return false;
        }
        let mut record = record;
        record.epoch = epoch;
        self.slot(epoch).try_publish(epoch, record)
    }

    /// Reserves and publishes one completion record, returning its sequence token if in window.
    ///
    /// A reserved epoch exclusively owns its slot: the bounded window plus the
    /// consumer's clear-before-advance rule guarantee the slot was cleared before
    /// `expected_epoch` advanced past `epoch - cap`, so no extra slot CAS is needed.
    #[inline]
    pub(super) fn publish_next(&self, record: CompletionRecord) -> Option<u64> {
        let cap = self.slots.len() as u64;
        let epoch = loop {
            let cur = self.next_epoch.seq.load(Ordering::Relaxed);
            let expected = self.expected_epoch.seq.load(Ordering::Acquire);
            if cur.wrapping_sub(expected) >= cap {
                return None;
            }
            let next = cur.wrapping_add(1);
            if self
                .next_epoch
                .seq
                .compare_exchange_weak(cur, next, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
            {
                break cur;
            }
        };
        let mut record = record;
        record.epoch = epoch;
        self.slot(epoch).publish_reserved(epoch, record);
        Some(epoch)
    }

    /// Checks a specific sequence token (may be out of order) without advancing the prefix.
    #[cfg(test)]
    #[inline]
    pub(super) fn try_complete(&self, epoch: u64) -> Option<CompletionRecord> {
        self.slot(epoch).try_complete(epoch)
    }

    /// True when the next expected completion slot has been published ready.
    ///
    /// Reads only consumer-owned state and the expected slot state, so empty
    /// polls never perform a read-modify-write or touch the producer cursor.
    #[inline]
    pub(super) fn has_ready(&self) -> bool {
        let expected = self.expected_epoch.seq.load(Ordering::Relaxed);
        self.slot(expected).state.load(Ordering::Acquire) == SLOT_READY
    }

    /// Drains the next contiguous expected sequence token if ready.
    ///
    /// Consumer authority is serialized by `drain_lock`. The slot is cleared
    /// *before* `expected_epoch` advances, so a fast producer can never observe
    /// `expected + cap` inside the bounded window while the old epoch's slot is
    /// still occupied or being cleared. An empty poll returns without touching
    /// `drain_lock`.
    pub(super) fn take_ready(&self) -> Option<CompletionRecord> {
        if !self.has_ready() {
            return None;
        }
        while self
            .expected_epoch
            .drain_lock
            .compare_exchange_weak(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            std::hint::spin_loop();
        }
        let expected = self.expected_epoch.seq.load(Ordering::Acquire);
        let result = match self.slot(expected).try_complete(expected) {
            Some(record) => {
                self.slot(expected).clear();
                // Release after clear() so any producer that observes the advanced window
                // through its Acquire load of `expected_epoch` also sees the cleared slot.
                self.expected_epoch
                    .seq
                    .store(expected.wrapping_add(1), Ordering::Release);
                Some(record)
            }
            None => None,
        };
        self.expected_epoch
            .drain_lock
            .store(false, Ordering::Release);
        result
    }

    /// Drains up to `out.len()` contiguous completions into `out`.
    pub(super) fn drain_ready(&self, out: &mut [CompletionRecord]) -> usize {
        let mut count = 0;
        while count < out.len() {
            let Some(record) = self.take_ready() else {
                break;
            };
            out[count] = record;
            count += 1;
        }
        count
    }

    #[cfg(test)]
    #[inline]
    pub(super) fn expected_epoch(&self) -> u64 {
        self.expected_epoch.seq.load(Ordering::Acquire)
    }

    /// True while published or reserved epochs have not yet been drained.
    #[inline]
    pub(super) fn has_pending(&self) -> bool {
        self.next_epoch.seq.load(Ordering::Acquire)
            != self.expected_epoch.seq.load(Ordering::Acquire)
    }

    #[cfg(test)]
    fn set_epochs(&self, value: u64) {
        self.next_epoch.seq.store(value, Ordering::Relaxed);
        self.expected_epoch.seq.store(value, Ordering::Relaxed);
    }
}

#[cfg(all(target_os = "linux", feature = "uring"))]
// 4 x 4*MAX_FRAME = ~1.05 MiB per link, keeping 4 registered links under an 8 MiB RLIMIT_MEMLOCK.
pub(super) const URING_RX_SLAB_BYTES: usize = MAX_FRAME * 4;

#[repr(C, align(64))]
pub(super) struct AlignedIndex {
    pub(super) val: AtomicUsize,
    /// Service-owned staged tail; published to `val` as one batched doorbell.
    pub(super) staged: AtomicUsize,
    /// Monotonic 64-bit doorbell sequence incremented once per published batch.
    pub(super) doorbell_seq: AtomicU64,
    _pad: [u8; 40],
}

impl AlignedIndex {
    pub(super) const fn new(v: usize) -> Self {
        Self {
            val: AtomicUsize::new(v),
            staged: AtomicUsize::new(v),
            doorbell_seq: AtomicU64::new(0),
            _pad: [0; 40],
        }
    }

    #[inline]
    pub(super) fn staged_tail(&self) -> usize {
        self.staged.load(Ordering::Relaxed)
    }

    #[inline]
    pub(super) fn set_staged_tail(&self, next: usize) {
        self.staged.store(next, Ordering::Relaxed);
    }

    /// Publishes any staged tail entries with one `Release` store. Returns true
    /// when a new batch tail was committed to `val`.
    pub(super) fn publish_staged(&self) -> bool {
        let staged = self.staged.load(Ordering::Relaxed);
        let published = self.val.load(Ordering::Relaxed);
        if staged == published {
            return false;
        }
        self.val.store(staged, Ordering::Release);
        self.doorbell_seq.fetch_add(1, Ordering::Release);
        true
    }
}

pub(super) struct TxSlot {
    pub(super) id: u64,
    pub(super) header: FrameHeader,
    pub(super) len: usize,
    pub(super) inline_decode: bool,
    pub(super) payload: Box<[u8]>,
}

impl TxSlot {
    pub(super) fn new() -> Self {
        Self {
            id: 0,
            header: FrameHeader::control(Kind::Ping, 0, 0, 0),
            len: 0,
            inline_decode: false,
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
    pub(super) inline_decode: bool,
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
            inline_decode: false,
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
    pub(super) inline_decode: bool,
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
            inline_decode: false,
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn alignment_contracts() {
        assert_eq!(std::mem::align_of::<AlignedSeq>(), 64);
        assert_eq!(std::mem::size_of::<AlignedSeq>() % 64, 0);
        assert_eq!(std::mem::align_of::<CompletionSlot>(), 64);
        assert_eq!(std::mem::size_of::<CompletionSlot>() % 64, 0);
        assert_eq!(std::mem::align_of::<AlignedIndex>(), 64);
        assert_eq!(std::mem::size_of::<AlignedIndex>(), 64);
        assert_eq!(std::mem::align_of::<ProducerEpoch>(), 64);
        assert_eq!(std::mem::align_of::<ConsumerEpoch>(), 64);
        assert_eq!(std::mem::size_of::<ConsumerEpoch>(), 64);
    }

    #[test]
    fn proxy_ring_batch_doorbell_and_boundaries() {
        let mut ring = PerseusProxyRing::<u64>::new(4);
        assert!(ring.is_empty());
        assert_eq!(ring.doorbell_seq(), 0);
        assert_eq!(ring.dequeue_batch(4, &mut [0u64; 4]), 0);
        assert_eq!(ring.enqueue_batch(&[]), 0);
        assert_eq!(ring.doorbell_seq(), 0);

        // A single batch publishes one tail and one doorbell sequence.
        assert_eq!(ring.enqueue_batch(&[10, 11, 12]), 3);
        assert_eq!(ring.doorbell_seq(), 3);
        assert_eq!(ring.producer_seq(), 3);
        assert_eq!(ring.len(), 3);

        let mut out = [0u64; 4];
        assert_eq!(ring.dequeue_batch(2, &mut out), 2);
        assert_eq!(out[..2], [10, 11]);
        assert_eq!(ring.consumer_seq(), 2);
        assert_eq!(ring.len(), 1);

        // Fill remaining capacity and verify full boundary rejects new entries.
        assert_eq!(ring.enqueue_batch(&[13, 14, 15, 16]), 3);
        assert_eq!(ring.doorbell_seq(), 6);
        assert!(ring.is_full());
        assert!(!ring.try_enqueue(99));
        assert_eq!(ring.enqueue_batch(&[99]), 0);

        assert_eq!(ring.dequeue_batch(4, &mut out), 4);
        assert_eq!(out[..4], [12, 13, 14, 15]);
        assert!(ring.is_empty());
        assert!(ring.try_enqueue(16));
        assert_eq!(ring.try_dequeue(), Some(16));
        assert_eq!(ring.try_dequeue(), None);
    }

    #[test]
    fn proxy_ring_wraps_sequence_tokens_across_many_batches() {
        let mut ring = PerseusProxyRing::<u64>::new(8);
        let mut out = [0u64; 8];
        let mut next_expected = 0u64;
        for batch in 0..200u64 {
            let base = batch * 5;
            let values: [u64; 5] = std::array::from_fn(|i| base + i as u64);
            assert_eq!(ring.enqueue_batch(&values), 5);
            let mut got = 0;
            while got < 5 {
                let n = ring.dequeue_batch(8, &mut out);
                if n == 0 {
                    std::hint::spin_loop();
                    continue;
                }
                for &v in &out[..n] {
                    assert_eq!(v, next_expected);
                    next_expected += 1;
                }
                got += n;
            }
        }
        assert_eq!(next_expected, 1000);
        assert_eq!(ring.doorbell_seq(), 1000);
        assert!(ring.is_empty());
    }

    #[test]
    fn proxy_ring_cross_thread_spsc_batch_round_trip() {
        use std::thread;

        let (mut producer, mut consumer) = PerseusProxyRing::<u64>::new_spsc(16);
        let total = 5_000u64;
        let prod_thread = thread::spawn(move || {
            let mut sent = 0u64;
            while sent < total {
                let count = ((total - sent) as usize).min(7);
                let batch: Vec<u64> = (0..count).map(|i| 100 + sent + i as u64).collect();
                let n = producer.enqueue_batch(&batch);
                sent += n as u64;
                if n == 0 {
                    std::thread::yield_now();
                }
            }
            producer.doorbell_seq()
        });
        let cons_thread = thread::spawn(move || {
            let mut expected = 100u64;
            let mut out = [0u64; 16];
            while expected < 100 + total {
                let n = consumer.dequeue_batch(16, &mut out);
                if n == 0 {
                    std::thread::yield_now();
                    continue;
                }
                for &v in &out[..n] {
                    assert_eq!(v, expected);
                    expected += 1;
                }
            }
            consumer.is_empty()
        });
        assert_eq!(prod_thread.join().unwrap(), total);
        assert!(cons_thread.join().unwrap());
    }

    #[test]
    fn completion_slot_epoch_out_of_order_across_threads() {
        use std::sync::Arc;
        use std::thread;

        let slot = CompletionSlot::new();
        slot.publish(2, CompletionRecord::new(22, 4096, 0xBEEF));
        assert!(slot.try_complete(1).is_none());
        let r2 = slot.try_complete(2).unwrap();
        assert_eq!(r2.wr_id, 22);
        assert_eq!(r2.bytes, 4096);
        assert_eq!(r2.imm, 0xBEEF);
        // Monotonic publication supersedes the previous epoch.
        slot.publish(3, CompletionRecord::new(33, 1024, 7));
        assert!(slot.try_complete(2).is_none());
        assert_eq!(slot.try_complete(3).unwrap().wr_id, 33);

        let tracker = Arc::new(SlotEpochTracker::new(16));
        assert!(!tracker.publish(16, CompletionRecord::new(16, 0, 0)));
        let producer = {
            let tracker = tracker.clone();
            thread::spawn(move || {
                // Publish epochs 0..=7 out of order (odds then evens).
                for epoch in (1..8).step_by(2) {
                    assert!(tracker.publish(epoch, CompletionRecord::new(epoch, epoch * 64, 0)));
                }
                for epoch in (0..8).step_by(2) {
                    assert!(tracker.publish(epoch, CompletionRecord::new(epoch, epoch * 64, 0)));
                }
            })
        };
        producer.join().unwrap();
        // Duplicate publish to an occupied slot is rejected.
        assert!(!tracker.publish(3, CompletionRecord::new(99, 1, 0)));
        assert_eq!(tracker.try_complete(7).unwrap().wr_id, 7);
        let mut out = [CompletionRecord::default(); 8];
        let n = tracker.drain_ready(&mut out);
        assert_eq!(n, 8);
        for (i, record) in out.iter().enumerate() {
            assert_eq!(record.epoch, i as u64);
            assert_eq!(record.wr_id, i as u64);
            assert_eq!(record.bytes, (i as u64) * 64);
        }
        assert_eq!(tracker.expected_epoch(), 8);
        assert!(tracker.take_ready().is_none());

        // Verify window capacity guard refuses overwrite of unconsumed epochs.
        let full = SlotEpochTracker::new(4);
        for i in 0..4 {
            assert_eq!(full.publish_next(CompletionRecord::new(i, 8, 0)), Some(i));
        }
        assert_eq!(full.reserve_epoch(), None);
        assert!(!full.publish(4, CompletionRecord::new(4, 8, 0)));
        assert_eq!(full.take_ready().unwrap().epoch, 0);
        assert_eq!(full.publish_next(CompletionRecord::new(4, 8, 0)), Some(4));

        // Verify zero slot collision across u64::MAX -> 0 wrap with cap=4 and expected=MAX-2.
        let wrap = SlotEpochTracker::new(4);
        let start = u64::MAX - 2;
        wrap.set_epochs(start);
        let expected_seq = [u64::MAX - 2, u64::MAX - 1, u64::MAX, 0];
        for (i, &seq) in expected_seq.iter().enumerate() {
            assert_eq!(
                wrap.publish_next(CompletionRecord::new(10 + i as u64, 4, 0)),
                Some(seq)
            );
        }
        assert_eq!(wrap.reserve_epoch(), None);
        for (i, &seq) in expected_seq.iter().enumerate() {
            let rec = wrap.take_ready().unwrap();
            assert_eq!(rec.epoch, seq);
            assert_eq!(rec.wr_id, 10 + i as u64);
        }
        assert_eq!(wrap.expected_epoch(), 1);
    }

    #[test]
    fn slot_epoch_clear_before_advance_and_stale_publisher_rejected() {
        let tracker = SlotEpochTracker::new(4);
        for i in 0..4u64 {
            assert_eq!(
                tracker.publish_next(CompletionRecord::new(i, 64, 0)),
                Some(i)
            );
        }
        let rec = tracker.take_ready().unwrap();
        assert_eq!(rec.epoch, 0);
        // `clear()` must have completed before `expected_epoch` advanced.
        assert_eq!(tracker.slot(0).state.load(Ordering::Acquire), SLOT_EMPTY);
        assert_eq!(tracker.expected_epoch(), 1);
        // A stale publisher cannot resurrect a consumed epoch after wraparound.
        assert!(!tracker.publish(0, CompletionRecord::new(99, 1, 0)));
        assert!(!tracker.publish(0u64.wrapping_sub(1), CompletionRecord::new(99, 1, 0)));
        assert_eq!(
            tracker.publish_next(CompletionRecord::new(4, 64, 0)),
            Some(4)
        );
        assert_eq!(tracker.take_ready().unwrap().wr_id, 1);

        // Across the u64::MAX -> 0 wrap, stale epochs also remain rejected.
        let wrap = SlotEpochTracker::new(4);
        let start = u64::MAX - 1;
        wrap.set_epochs(start);
        for i in 0..3u64 {
            assert!(wrap.publish_next(CompletionRecord::new(i, 8, 0)).is_some());
        }
        assert_eq!(wrap.take_ready().unwrap().epoch, start);
        assert!(!wrap.publish(start.wrapping_sub(1), CompletionRecord::new(7, 8, 0)));
        assert_eq!(wrap.slot(start).state.load(Ordering::Acquire), SLOT_EMPTY);
    }

    #[test]
    fn slot_epoch_empty_poll_skips_drain_lock_and_exact_ready_gate() {
        let tracker = SlotEpochTracker::new(4);
        assert!(!tracker.has_ready());
        // Holding the drain lock must not block an empty poll: the fast path returns
        // before touching the lock or producer cursor (regression test for empty CAS).
        tracker
            .expected_epoch
            .drain_lock
            .store(true, Ordering::Release);
        let mut out = [CompletionRecord::default(); 4];
        assert!(tracker.take_ready().is_none());
        assert_eq!(tracker.drain_ready(&mut out), 0);
        assert!(!tracker.has_pending());
        tracker
            .expected_epoch
            .drain_lock
            .store(false, Ordering::Release);

        // Publishing a completion trips the ready gate; draining it advances exactly once
        // and leaves the slot empty for the next producer cycle.
        assert_eq!(
            tracker.publish_next(CompletionRecord::new(7, 64, 0)),
            Some(0)
        );
        assert!(tracker.has_ready());
        assert_eq!(tracker.drain_ready(&mut out), 1);
        assert_eq!(out[0].bytes, 64);
        assert!(!tracker.has_ready());
        assert_eq!(tracker.drain_ready(&mut out), 0);
        assert!(!tracker.has_pending());
        assert_eq!(tracker.slot(0).state.load(Ordering::Acquire), SLOT_EMPTY);
    }

    #[test]
    fn slot_epoch_concurrent_producer_consumer_stress_across_wrap() {
        use std::sync::Arc;
        use std::thread;

        const CAP: usize = 8;
        const TOTAL: u64 = 50_000;
        let tracker = Arc::new(SlotEpochTracker::new(CAP));
        let start = u64::MAX - 37;
        tracker.set_epochs(start);
        let producer = {
            let tracker = tracker.clone();
            thread::spawn(move || {
                let mut produced = 0u64;
                while produced < TOTAL {
                    let seq = start.wrapping_add(produced);
                    let record = CompletionRecord::new(seq, produced * 3 + 1, 0);
                    if tracker.publish_next(record).is_some() {
                        produced += 1;
                    } else {
                        std::hint::spin_loop();
                    }
                }
            })
        };
        let consumer = {
            let tracker = tracker.clone();
            thread::spawn(move || {
                let mut records = Vec::with_capacity(TOTAL as usize);
                while records.len() < TOTAL as usize {
                    if let Some(rec) = tracker.take_ready() {
                        records.push(rec);
                    } else {
                        std::hint::spin_loop();
                    }
                }
                records
            })
        };
        producer.join().unwrap();
        let records = consumer.join().unwrap();
        for (i, rec) in records.iter().enumerate() {
            let seq = start.wrapping_add(i as u64);
            assert_eq!(rec.epoch, seq);
            assert_eq!(rec.wr_id, seq);
            assert_eq!(rec.bytes, (i as u64) * 3 + 1);
        }
        assert_eq!(tracker.expected_epoch(), start.wrapping_add(TOTAL));
        assert!(!tracker.has_pending());
        assert!(tracker.take_ready().is_none());
        assert!(
            tracker
                .slots
                .iter()
                .all(|s| s.state.load(Ordering::Acquire) == SLOT_EMPTY)
        );
    }

    #[test]
    fn aligned_index_staged_publish_and_decode_classification() {
        let index = AlignedIndex::new(0);
        assert!(!index.publish_staged());
        index.set_staged_tail(3);
        assert!(index.publish_staged());
        assert_eq!(index.val.load(Ordering::Acquire), 3);
        assert_eq!(index.doorbell_seq.load(Ordering::Acquire), 1);
        assert!(!index.publish_staged());

        assert!(decode_is_inline(0));
        assert!(decode_is_inline(INLINE_DECODE_MAX));
        assert!(!decode_is_inline(INLINE_DECODE_MAX + 1));
        let d = ProxyDescriptor::new(7, INLINE_DECODE_MAX);
        assert!(d.inline_decode);
        let d = ProxyDescriptor::new(8, INLINE_DECODE_MAX + 1);
        assert!(!d.inline_decode);
    }
}
