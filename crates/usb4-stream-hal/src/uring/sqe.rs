use super::{RegisteredBuffer, UringLink};
use io_uring::{opcode, squeue, types};
use std::{os::fd::AsRawFd, sync::Arc};
use usb4_proto::{Error, Result};

impl UringLink {
    pub(super) fn push(
        &mut self,
        entry: squeue::Entry,
        index: usize,
        lease: Option<Arc<RegisteredBuffer>>,
    ) -> Result<()> {
        let ring = self.ring.as_mut().ok_or(Error::Disconnected)?;
        // SAFETY: entry pointers reference registered, stable buffers. Single owner
        // serializes the SQ and never reuses an active read/write buffer half.
        unsafe { ring.submission().push(&entry) }.map_err(|_| Error::Exhausted)?;
        self.active[index] = true;
        if index < 2 {
            self.leases[index] = lease;
        }
        Ok(())
    }

    fn build_read_sqe(&self, offset: usize, len: u32) -> squeue::Entry {
        let rx = self.rx.as_ref().unwrap();
        // SAFETY: caller guarantees `offset <= rx.size` and the RX buffer is idle.
        let ptr = unsafe { rx.pointer.as_ptr().add(offset) };
        if self.registered_fd {
            opcode::ReadFixed::new(types::Fixed(0), ptr, len, 2)
                .offset(u64::MAX)
                .build()
                .user_data(1)
        } else {
            opcode::ReadFixed::new(types::Fd(self.file.as_raw_fd()), ptr, len, 2)
                .offset(u64::MAX)
                .build()
                .user_data(1)
        }
    }

    pub(super) fn build_write_sqe(&self, buf_idx: usize) -> squeue::Entry {
        let tx = self.tx[buf_idx].as_ref().unwrap();
        // SAFETY: caller guarantees `tx_pos[buf_idx] < tx_len[buf_idx] <= tx.size`.
        let ptr = unsafe { tx.pointer.as_ptr().add(self.tx_pos[buf_idx]) };
        let len = (self.tx_len[buf_idx] - self.tx_pos[buf_idx]) as u32;
        if self.registered_fd {
            opcode::WriteFixed::new(types::Fixed(0), ptr, len, buf_idx as u16)
                .offset(u64::MAX)
                .build()
                .user_data(2)
        } else {
            opcode::WriteFixed::new(types::Fd(self.file.as_raw_fd()), ptr, len, buf_idx as u16)
                .offset(u64::MAX)
                .build()
                .user_data(2)
        }
    }

    pub(super) fn build_poll_sqe(
        &self,
        events: i16,
        user_data: u64,
        link_next: bool,
    ) -> squeue::Entry {
        let mut entry = if self.registered_fd {
            opcode::PollAdd::new(types::Fixed(0), events as u32)
                .build()
                .user_data(user_data)
        } else {
            opcode::PollAdd::new(types::Fd(self.file.as_raw_fd()), events as u32)
                .build()
                .user_data(user_data)
        };
        if link_next {
            entry = entry.flags(squeue::Flags::IO_LINK);
        }
        entry
    }

    pub(super) fn next_tx_to_submit(&self) -> Option<usize> {
        if self.tx_flight.is_some() {
            return None;
        }
        let first = self.tx_fill ^ 1;
        if self.tx_pos[first] < self.tx_len[first] {
            Some(first)
        } else if self.tx_pos[self.tx_fill] < self.tx_len[self.tx_fill] {
            Some(self.tx_fill)
        } else {
            None
        }
    }

    pub(super) fn schedule(&mut self, allow_rx: bool) -> Result<()> {
        if self.closing || self.closed {
            return Ok(());
        }
        let mut pushed = false;
        if allow_rx && !self.active[0] && !self.active[2] {
            let rx = self.rx.as_ref().unwrap();
            // SAFETY: no active ReadFixed on `rx` and no borrowed frames live across `schedule()`.
            unsafe { rx.mutate(0..rx.size, |bytes| self.framer.compact(bytes)) };
            let end = self.framer.end();
            let capacity = rx.size;
            if capacity > end {
                let len = (capacity - end) as u32;
                let lease = self.rx.clone();
                if self.wait[0] {
                    self.poll_failed[0] = false;
                    let poll_entry = self.build_poll_sqe(libc::POLLIN, 3, true);
                    let read_entry = self.build_read_sqe(end, len);
                    self.push(poll_entry, 2, None)?;
                    self.push(read_entry, 0, lease)?;
                } else {
                    let read_entry = self.build_read_sqe(end, len);
                    self.push(read_entry, 0, lease)?;
                }
                pushed = true;
            }
        }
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
            pushed = true;
        }
        if pushed {
            Self::submit_retry(self.ring.as_ref().unwrap())?;
        }
        Ok(())
    }

    pub(super) fn drain(&mut self) -> Result<bool> {
        let mut completions = [(0u64, 0i32); 32];
        let mut n = 0;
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
        let mut first_error = None;
        for &(id, result) in &completions[..n] {
            if !(1..=4).contains(&id) {
                continue;
            }
            self.active[id as usize - 1] = false;
            if id <= 2 {
                self.leases[id as usize - 1].take();
            }
            if result == -libc::ECANCELED {
                if self.closing {
                    continue;
                }
                if id <= 2 && self.poll_failed[id as usize - 1] {
                    self.poll_failed[id as usize - 1] = false;
                    if id == 2 {
                        self.tx_flight = None;
                    }
                    continue;
                }
            }
            if result == -libc::EINTR {
                if id == 2 {
                    self.tx_flight = None;
                }
                continue;
            }
            if result < 0 {
                if id == 2 {
                    self.tx_flight = None;
                }
                if result == -libc::EAGAIN && (id == 1 || id == 2) {
                    self.wait[id as usize - 1] = true;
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
                        self.closed = true;
                        continue;
                    }
                    let rx_size = self.rx.as_ref().unwrap().size;
                    if let Err(error) = self.framer.filled(result as usize, rx_size) {
                        first_error.get_or_insert(error);
                    }
                }
                2 => {
                    self.wait[1] = false;
                    let idx = self.tx_flight.take().unwrap_or(self.tx_fill ^ 1);
                    if result == 0 {
                        first_error.get_or_insert(Error::Disconnected);
                        continue;
                    }
                    let written = result as usize;
                    self.tx_pos[idx] += written;
                    self.head_written += written;
                    while let Some(&(pid, pbytes)) = self.pending.front() {
                        if self.head_written < pbytes {
                            break;
                        }
                        self.head_written -= pbytes;
                        self.pending.pop_front();
                        self.completed.push_back((pid, pbytes));
                    }
                    if self.tx_pos[idx] == self.tx_len[idx] {
                        self.tx_pos[idx] = 0;
                        self.tx_len[idx] = 0;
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
                            // SAFETY: self.file is a live owned fd and avail is a valid initialized c_int out-pointer.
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
        first_error.map_or(Ok(n > 0), Err)
    }
}
