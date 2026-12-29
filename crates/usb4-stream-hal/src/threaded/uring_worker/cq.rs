use super::super::rings::{CTRL_RING_CAP, TX_RING_CAP, URING_RX_SLAB_BYTES};
use super::{TxFlight, UringWorker};
use crate::os::wake_fd;
use std::{
    os::fd::AsRawFd,
    sync::atomic::{Ordering, fence},
};
use usb4_proto::{Error, Result};

impl UringWorker {
    pub(super) fn drain_cqes(&mut self, progressed: &mut bool) -> Result<()> {
        let mut completions = [(0u64, 0i32); 32];
        let mut n = 0usize;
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
        if n > 0 {
            *progressed = true;
        }
        let mut first_error = None;
        let mut completed_bulk_bytes: u64 = 0;
        let rx_wake = self.rings.rx_wake.write_fd();

        for &(id, result) in &completions[..n] {
            if !(1..=4).contains(&id) {
                continue;
            }
            self.active[id as usize - 1] = false;
            if result == -libc::ECANCELED {
                if id == 2 {
                    self.tx_flight = TxFlight::None;
                } else if id == 1 && self.poll_failed[0] {
                    self.poll_failed[0] = false;
                }
                continue;
            }
            if result == -libc::EINTR {
                if id == 2 {
                    self.tx_flight = TxFlight::None;
                }
                continue;
            }
            if result < 0 {
                if id == 2 {
                    self.tx_flight = TxFlight::None;
                }
                if result == -libc::EAGAIN && (id == 1 || id == 2) {
                    self.wait[id as usize - 1] = true;
                    continue;
                }
                if id == 2 && self.eof && matches!(-result, libc::EPIPE | libc::ECONNRESET) {
                    self.tx_closed = true;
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
                        self.eof = true;
                        if !self.framer.is_empty() {
                            first_error.get_or_insert(Error::Protocol("EOF inside stream frame"));
                        }
                        continue;
                    }
                    if let Err(err) = self.framer.filled(result as usize, URING_RX_SLAB_BYTES) {
                        first_error.get_or_insert(err);
                    } else if self.is_tcp && self.quickack && result < 4096 {
                        crate::usb4_ip::rearm_quickack(self.file.as_raw_fd());
                    }
                }
                2 => {
                    self.wait[1] = false;
                    let flight = std::mem::replace(&mut self.tx_flight, TxFlight::None);
                    if result == 0 {
                        first_error.get_or_insert(Error::Disconnected);
                        continue;
                    }
                    let mut rem_written = result as usize;
                    match flight {
                        TxFlight::None => {}
                        TxFlight::Ctrl { mut start_h, count } => {
                            let end_h = start_h.wrapping_add(count);
                            while rem_written > 0 && start_h != end_h {
                                let idx = start_h & (CTRL_RING_CAP - 1);
                                // SAFETY: worker exclusively updates `slot.written` until advancing `ctrl_tx_head`.
                                let slot = unsafe { &mut *self.rings.ctrl_tx_slots[idx].get() };
                                let total = slot.wire_len;
                                let need = total - slot.written;
                                if rem_written >= need {
                                    rem_written -= need;
                                    completed_bulk_bytes += total as u64;
                                    slot.written = 0;
                                    start_h = start_h.wrapping_add(1);
                                } else {
                                    slot.written += rem_written;
                                    rem_written = 0;
                                }
                            }
                            if start_h != self.rings.ctrl_tx_head.val.load(Ordering::Relaxed) {
                                self.rings
                                    .ctrl_tx_head
                                    .val
                                    .store(start_h, Ordering::Release);
                            }
                        }
                        TxFlight::Bulk { mut start_h, count } => {
                            let end_h = start_h.wrapping_add(count);
                            while rem_written > 0 && start_h != end_h {
                                let idx = start_h & (TX_RING_CAP - 1);
                                // SAFETY: worker exclusively updates `slot.written` and drops `ext`
                                // after the write CQE completes, before advancing `tx_head`.
                                let slot = unsafe { &mut *self.rings.tx_slots[idx].get() };
                                let total = slot.wire_len;
                                let need = total - slot.written;
                                if rem_written >= need {
                                    rem_written -= need;
                                    slot.ext = None;
                                    slot.written = 0;
                                    completed_bulk_bytes += total as u64;
                                    start_h = start_h.wrapping_add(1);
                                } else {
                                    slot.written += rem_written;
                                    rem_written = 0;
                                }
                            }
                            if start_h != self.rings.tx_head.val.load(Ordering::Relaxed) {
                                self.rings.tx_head.val.store(start_h, Ordering::Release);
                            }
                        }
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
                            // SAFETY: live owned fd and initialized out-pointer.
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
        if completed_bulk_bytes > 0 {
            self.rings
                .tx_completed_bytes
                .fetch_add(completed_bulk_bytes, Ordering::Release);
            fence(Ordering::SeqCst);
            if self.rings.service_sleeping.load(Ordering::Relaxed) {
                wake_fd(rx_wake);
            }
        }
        first_error.map_or(Ok(()), Err)
    }
}
