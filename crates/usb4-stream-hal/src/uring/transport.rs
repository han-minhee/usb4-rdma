use super::{TX_TOTAL_CAP, UringLink};
use crate::{Event, FastPoll, LinkCapabilities, StreamTransport};
use io_uring::opcode;
use std::{
    os::fd::{AsRawFd, RawFd},
    time::{Duration, Instant},
};
use usb4_proto::{
    Error, Result,
    protocol::{FrameHeader, Packet},
};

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
