use crate::memory::INLINE_DECODE_MAX;
use crate::os::WakeChannel;
use std::{
    cell::Cell,
    sync::atomic::{AtomicBool, Ordering, fence},
};
use usb4_proto::{
    Error, Result,
    protocol::{CHUNK, EAGER_INLINE_MAX, FLAG_HEADER_CRC, FrameHeader, HEADER},
};

use super::super::*;

/// Publish pending staged entries once the local batch reaches this size.
pub(super) const PROXY_BATCH_WATERMARK: usize = 16;

/// Small frames (<= 16 KiB) publish immediately instead of waiting for a batch
/// watermark or the worker to catch up, so single-packet send/recv and 10-14 KiB
/// AllReduce writes avoid coalescing delay.
pub(super) const SMALL_TX_IMMEDIATE_MAX: usize = 16 * 1024;

/// Whether a submission must publish its doorbell immediately.
#[inline]
pub(super) const fn submission_is_immediate(is_data_plane: bool, len: usize) -> bool {
    !is_data_plane || len <= SMALL_TX_IMMEDIATE_MAX
}

/// Publishes any staged tail with one `Release` store. Returns true when a
/// new batch tail became visible.
#[inline]
pub(super) fn publish_index(index: &AlignedIndex) -> bool {
    index.publish_staged()
}

#[inline]
fn publish_with_wake(
    index: &AlignedIndex,
    worker_sleeping: &AtomicBool,
    tx_wake: &WakeChannel,
) -> bool {
    let changed = publish_index(index);
    if changed {
        fence(Ordering::SeqCst);
        // Only wake once per batch and only if the worker is actually sleeping.
        if worker_sleeping.load(Ordering::Relaxed) {
            tx_wake.wake();
        }
    }
    changed
}

/// Decides whether to flush the staged doorbell batch immediately.
fn record_submission(
    index: &AlignedIndex,
    head: &AlignedIndex,
    worker_sleeping: &AtomicBool,
    tx_wake: &WakeChannel,
    immediate: bool,
) {
    if immediate {
        let _ = publish_with_wake(index, worker_sleeping, tx_wake);
        return;
    }
    let published_before = index.val.load(Ordering::Relaxed);
    let staged_after = index.staged_tail();
    let pending = staged_after.wrapping_sub(published_before);
    let worker_caught_up = published_before.wrapping_sub(head.val.load(Ordering::Acquire)) == 0;
    let should_publish = worker_sleeping.load(Ordering::Relaxed)
        || worker_caught_up
        || pending >= PROXY_BATCH_WATERMARK;
    if should_publish {
        let _ = publish_with_wake(index, worker_sleeping, tx_wake);
    }
}

/// Reserves the next staged TX slot index under the ring's `cap` limit.
fn reserve_tail_slot(
    index: &AlignedIndex,
    head: &AlignedIndex,
    cached_head: &Cell<usize>,
    cap: usize,
) -> Option<usize> {
    let t = index.staged_tail();
    if t.wrapping_sub(cached_head.get()) >= cap {
        let h = head.val.load(Ordering::Acquire);
        cached_head.set(h);
        if t.wrapping_sub(h) >= cap {
            return None;
        }
    }
    Some(t)
}

impl ThreadedLink {
    #[inline]
    pub(super) fn has_staged_tx(&self) -> bool {
        match &self.mode {
            RingKind::Generic(r) => {
                r.tx_tail.staged_tail() != r.tx_tail.val.load(Ordering::Relaxed)
            }
            RingKind::Direct(r) => r.tx_tail.staged_tail() != r.tx_tail.val.load(Ordering::Relaxed),
        }
    }

    #[inline]
    pub(super) fn has_staged_ctrl(&self) -> bool {
        match &self.mode {
            RingKind::Generic(_) => self.has_staged_tx(),
            RingKind::Direct(r) => {
                r.ctrl_tx_tail.staged_tail() != r.ctrl_tx_tail.val.load(Ordering::Relaxed)
            }
        }
    }

    /// Checks submit capacity against `staged_tail()` so deferred batch entries
    /// are accounted for identically to `reserve_tail_slot`.
    pub(super) fn can_submit_staged_with_limit(&self, limit: usize) -> bool {
        let (error, tx_head, tx_tail) = match &self.mode {
            RingKind::Generic(r) => (&r.error, &r.tx_head, &r.tx_tail),
            RingKind::Direct(r) => (&r.error, &r.tx_head, &r.tx_tail),
        };
        if error.load(Ordering::Acquire) {
            return false;
        }
        let t = tx_tail.staged_tail();
        if t.wrapping_sub(self.cached_tx_head.get()) < limit {
            return true;
        }
        let h = tx_head.val.load(Ordering::Acquire);
        self.cached_tx_head.set(h);
        t.wrapping_sub(h) < limit
    }

    pub(super) fn can_submit_ctrl_staged(&self) -> bool {
        match &self.mode {
            RingKind::Generic(_) => self.can_submit_staged_with_limit(RING_CAP),
            RingKind::Direct(r) => {
                if r.error.load(Ordering::Acquire) {
                    return false;
                }
                let t = r.ctrl_tx_tail.staged_tail();
                if t.wrapping_sub(self.cached_ctrl_tx_head.get()) < CTRL_RING_CAP {
                    return true;
                }
                let h = r.ctrl_tx_head.val.load(Ordering::Acquire);
                self.cached_ctrl_tx_head.set(h);
                t.wrapping_sub(h) < CTRL_RING_CAP
            }
        }
    }

    /// Flushes any deferred submission batch, publishing staged tails with one
    /// `Release` store and waking the worker at most once per batch.
    pub(super) fn flush_pending_tx(&self) {
        match &self.mode {
            RingKind::Generic(r) => {
                if publish_index(&r.tx_tail) {
                    fence(Ordering::SeqCst);
                    if r.worker_sleeping.load(Ordering::Relaxed) {
                        r.tx_wake.wake();
                    }
                }
            }
            RingKind::Direct(r) => {
                let ctrl = publish_index(&r.ctrl_tx_tail);
                let bulk = publish_index(&r.tx_tail);
                if ctrl || bulk {
                    fence(Ordering::SeqCst);
                    if r.worker_sleeping.load(Ordering::Relaxed) {
                        r.tx_wake.wake();
                    }
                }
            }
        }
    }

    pub(super) fn try_submit_with_inner(
        &mut self,
        header: &FrameHeader,
        fill: &mut dyn FnMut(&mut [u8]) -> Result<()>,
    ) -> Result<Option<u64>> {
        header.validate()?;
        let len = header.length as usize;
        if len > CHUNK {
            return Err(Error::Protocol("payload exceeds chunk"));
        }
        let cap = if header.kind.is_data_plane() {
            RING_CAP - 8
        } else {
            RING_CAP
        };
        let inline_decode = decode_is_inline(len);
        match &self.mode {
            RingKind::Generic(r) => {
                take_error(&r.error, &r.cause)?;
                let Some(t) = reserve_tail_slot(&r.tx_tail, &r.tx_head, &self.cached_tx_head, cap)
                else {
                    return Ok(None);
                };
                let id = self.next_tx_id;
                self.next_tx_id = id.checked_add(1).ok_or(Error::Exhausted)?;
                let idx = t & (RING_CAP - 1);
                // SAFETY: Service exclusively writes tx_slots[tx_tail] while ring is non-full;
                // staged tail reserves this slot before the Release doorbell publishes it.
                let slot = unsafe { &mut *r.tx_slots[idx].get() };
                slot.id = id;
                slot.header = *header;
                slot.len = len;
                slot.inline_decode = inline_decode;
                fill(&mut slot.payload[..len])?;
                r.tx_tail.set_staged_tail(t.wrapping_add(1));
                record_submission(
                    &r.tx_tail,
                    &r.tx_head,
                    &r.worker_sleeping,
                    &r.tx_wake,
                    submission_is_immediate(header.kind.is_data_plane(), len),
                );
                Ok(Some(id))
            }
            RingKind::Direct(r) => {
                take_error(&r.error, &r.cause)?;
                if r.closed.load(Ordering::Acquire) {
                    return Err(Error::Disconnected);
                }
                if !header.kind.is_data_plane() && len <= EAGER_INLINE_MAX {
                    let Some(t) = reserve_tail_slot(
                        &r.ctrl_tx_tail,
                        &r.ctrl_tx_head,
                        &self.cached_ctrl_tx_head,
                        CTRL_RING_CAP,
                    ) else {
                        return Ok(None);
                    };
                    let id = self.next_tx_id;
                    self.next_tx_id = id.checked_add(1).ok_or(Error::Exhausted)?;
                    let idx = t & (CTRL_RING_CAP - 1);
                    // SAFETY: Service exclusively writes ctrl_tx_slots[ctrl_tx_tail] while ring
                    // is non-full; staged tail reserves it before doorbell publication.
                    let slot = unsafe { &mut *r.ctrl_tx_slots[idx].get() };
                    slot.header = *header;
                    slot.payload_len = len;
                    slot.written = 0;
                    slot.inline_decode = inline_decode;
                    fill(&mut slot.frame[HEADER..HEADER + len])?;
                    r.ctrl_tx_tail.set_staged_tail(t.wrapping_add(1));
                    record_submission(
                        &r.ctrl_tx_tail,
                        &r.ctrl_tx_head,
                        &r.worker_sleeping,
                        &r.tx_wake,
                        true,
                    );
                    return Ok(Some(id));
                }
                let direct_cap = if header.kind.is_data_plane() {
                    BULK_MAX_QUEUED
                } else {
                    TX_RING_CAP
                };
                let Some(t) =
                    reserve_tail_slot(&r.tx_tail, &r.tx_head, &self.cached_tx_head, direct_cap)
                else {
                    return Ok(None);
                };
                let id = self.next_tx_id;
                self.next_tx_id = id.checked_add(1).ok_or(Error::Exhausted)?;
                let idx = t & (TX_RING_CAP - 1);
                // SAFETY: Service exclusively writes tx_slots[tx_tail] while ring is non-full;
                // staged tail reserves this slot until the Release doorbell publishes it.
                let slot = unsafe { &mut *r.tx_slots[idx].get() };
                slot.header = *header;
                slot.payload_len = len;
                slot.written = 0;
                slot.ext = None;
                slot.inline_decode = inline_decode;
                fill(&mut slot.frame[HEADER..HEADER + len])?;
                r.tx_tail.set_staged_tail(t.wrapping_add(1));
                record_submission(
                    &r.tx_tail,
                    &r.tx_head,
                    &r.worker_sleeping,
                    &r.tx_wake,
                    submission_is_immediate(header.kind.is_data_plane(), len),
                );
                Ok(Some(id))
            }
        }
    }

    pub(super) fn try_submit_zero_copy_inner(
        &mut self,
        header: &FrameHeader,
        buf: crate::memory::TxBufferRef,
    ) -> Result<Option<u64>> {
        if !header.kind.is_data_plane() || (header.flags & FLAG_HEADER_CRC) == 0 {
            return Ok(None);
        }
        let RingKind::Direct(r) = &self.mode else {
            return Ok(None);
        };
        header.validate()?;
        let len = header.length as usize;
        if len != buf.len() || len > CHUNK {
            return Err(Error::Protocol("zero-copy payload length mismatch"));
        }
        if len > 0 && buf.as_ptr().is_null() {
            return Err(Error::Protocol("null zero-copy buffer pointer"));
        }
        take_error(&r.error, &r.cause)?;
        if r.closed.load(Ordering::Acquire) {
            return Err(Error::Disconnected);
        }
        let Some(t) = reserve_tail_slot(
            &r.tx_tail,
            &r.tx_head,
            &self.cached_tx_head,
            BULK_MAX_QUEUED,
        ) else {
            return Ok(None);
        };
        let id = self.next_tx_id;
        self.next_tx_id = id.checked_add(1).ok_or(Error::Exhausted)?;
        let idx = t & (TX_RING_CAP - 1);
        // SAFETY: Service exclusively writes tx_slots[tx_tail] while ring is non-full;
        // staged tail reserves this slot before the Release doorbell publishes it.
        let slot = unsafe { &mut *r.tx_slots[idx].get() };
        slot.header = *header;
        slot.payload_len = len;
        slot.written = 0;
        if len <= INLINE_DECODE_MAX {
            // Piggyback <= 14 KiB decode vectors directly into the pre-allocated
            // header+payload frame, avoiding scatter-gather descriptor indirection.
            if len > 0 {
                // SAFETY: `len > 0`, `buf.as_ptr()` was checked non-null above, `buf`
                // stays mapped for `len` bytes, and `slot.frame[HEADER..]` is exclusively
                // owned and non-overlapping with external `buf` memory. Raw pointer copy
                // avoids creating a shared `&[u8]` borrow over potentially mutable mappings.
                unsafe {
                    std::ptr::copy_nonoverlapping(
                        buf.as_ptr(),
                        slot.frame[HEADER..].as_mut_ptr(),
                        len,
                    );
                }
            }
            slot.ext = None;
            slot.inline_decode = true;
        } else {
            slot.ext = Some(buf);
            slot.inline_decode = false;
        }
        r.tx_tail.set_staged_tail(t.wrapping_add(1));
        record_submission(
            &r.tx_tail,
            &r.tx_head,
            &r.worker_sleeping,
            &r.tx_wake,
            len <= SMALL_TX_IMMEDIATE_MAX,
        );
        Ok(Some(id))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn small_submission_immediate_boundary() {
        assert!(submission_is_immediate(false, 0));
        assert!(submission_is_immediate(true, 0));
        assert!(submission_is_immediate(true, 64));
        assert!(submission_is_immediate(true, SMALL_TX_IMMEDIATE_MAX));
        assert!(!submission_is_immediate(true, SMALL_TX_IMMEDIATE_MAX + 1));
    }
}
