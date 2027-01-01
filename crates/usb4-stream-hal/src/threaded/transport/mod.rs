use crate::{Event, FastPoll, LinkCapabilities, StreamTransport};
use std::{os::fd::RawFd, sync::atomic::Ordering};
use usb4_proto::{Result, protocol::FrameHeader, protocol::Packet};

use super::*;

mod poll;
mod submit;

impl StreamTransport for ThreadedLink {
    fn capabilities(&self) -> LinkCapabilities {
        self.caps
    }

    fn raw_fd(&self) -> Option<RawFd> {
        Some(match &self.mode {
            RingKind::Generic(r) => r.rx_wake.read_fd(),
            RingKind::Direct(r) => r.rx_wake.read_fd(),
        })
    }

    fn drain_completed_bytes(&mut self) -> u64 {
        match &self.mode {
            RingKind::Generic(_) => 0,
            RingKind::Direct(r) => {
                let mut bytes = 0u64;
                // Empty polls must not touch the tracker lock or producer-owned
                // cursor: only read the expected slot state and skip when empty.
                if self.tx_completions.has_ready() {
                    let mut batch = [CompletionRecord::default(); 32];
                    loop {
                        let n = self.tx_completions.drain_ready(&mut batch);
                        if n == 0 {
                            break;
                        }
                        bytes = bytes.saturating_add(
                            batch[..n].iter().map(|record| record.bytes).sum::<u64>(),
                        );
                        if n < batch.len() {
                            break;
                        }
                    }
                }
                if r.tx_completed_bytes.load(Ordering::Relaxed) != 0 {
                    bytes = bytes.saturating_add(r.tx_completed_bytes.swap(0, Ordering::AcqRel));
                }
                bytes
            }
        }
    }

    fn set_consumer_sleeping(&self, sleeping: bool) {
        if sleeping {
            // Ensure no deferred staged TX batch stays invisible while the service sleeps.
            self.flush_pending_tx();
        }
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
                    || r.ctrl_rx_head.val.load(Ordering::Relaxed)
                        != r.ctrl_rx_tail.val.load(Ordering::SeqCst)
                    || r.rx_head.val.load(Ordering::Relaxed) != r.rx_tail.val.load(Ordering::SeqCst)
                    || r.tx_completed_bytes.load(Ordering::SeqCst) != 0
                    || self.tx_completions.has_ready()
                    || self.tx_completions.has_pending()
            }
        }
    }

    fn drain_wake_fd(&self) {
        let fd = match &self.mode {
            RingKind::Generic(r) => r.rx_wake.read_fd(),
            RingKind::Direct(r) => r.rx_wake.read_fd(),
        };
        crate::os::drain_fd(fd);
    }

    fn can_submit_direct(&self) -> bool {
        let limit = match &self.mode {
            RingKind::Generic(_) => RING_CAP,
            RingKind::Direct(_) => TX_RING_CAP,
        };
        if self.has_staged_tx() {
            self.can_submit_staged_with_limit(limit)
        } else {
            self.can_submit_with_limit(limit)
        }
    }

    fn can_submit_data(&self) -> bool {
        let limit = match &self.mode {
            RingKind::Generic(_) => RING_CAP - 8,
            RingKind::Direct(_) => BULK_MAX_QUEUED,
        };
        if self.has_staged_tx() {
            self.can_submit_staged_with_limit(limit)
        } else {
            self.can_submit_with_limit(limit)
        }
    }

    fn can_submit_control(&self) -> bool {
        if self.has_staged_ctrl() {
            self.can_submit_ctrl_staged()
        } else {
            self.can_submit_ctrl()
        }
    }

    fn try_submit(&mut self, p: &Packet) -> Result<Option<u64>> {
        if p.header.length as usize != p.data().len() {
            return Err(usb4_proto::Error::Protocol("payload length changed"));
        }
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
        self.try_submit_with_inner(header, fill)
    }

    fn try_submit_zero_copy(
        &mut self,
        header: &FrameHeader,
        buf: crate::memory::TxBufferRef,
    ) -> Result<Option<u64>> {
        self.try_submit_zero_copy_inner(header, buf)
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
        self.flush_pending_tx();
        self.poll_fast_inner(on_rx)
    }

    fn poll_fast_batch(
        &mut self,
        max: usize,
        on_rx: &mut dyn FnMut(FrameHeader, &[u8]) -> Result<bool>,
        on_event: &mut dyn FnMut(Event) -> Result<()>,
    ) -> Result<usize> {
        self.flush_pending_tx();
        self.poll_fast_batch_inner(max, on_rx, on_event)
    }

    fn flush(&mut self) -> Result<()> {
        self.flush_pending_tx();
        Ok(())
    }

    fn shutdown(&mut self) -> Result<()> {
        self.flush_pending_tx();
        match &self.mode {
            RingKind::Generic(r) => {
                r.stop.store(true, Ordering::Release);
                r.tx_wake.wake();
            }
            RingKind::Direct(r) => {
                r.stop.store(true, Ordering::Release);
                r.tx_wake.wake();
            }
        }
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
        Ok(())
    }
}
