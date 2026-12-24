use super::*;
use crate::rdma::AccessFlags;
use std::{
    io::{Read, Write},
    os::{
        fd::{AsRawFd, OwnedFd, RawFd},
        unix::net::UnixStream,
    },
    path::Path,
    sync::atomic::{Ordering, fence},
    time::Duration,
};

use super::fd_pass::*;

pub struct Client {
    pub(super) map: Mapping,
    pub(super) socket: UnixStream,
    pub(super) wake_fd: OwnedFd,
    pub(super) client_wake_fd: OwnedFd,
    pub welcome: Welcome,
    pub(super) leased: [bool; SLOTS],
    pub(super) next_slot: usize,
    pub(super) control_poisoned: bool,
}

impl Client {
    pub fn connect(path: &Path) -> Result<Self> {
        let socket = UnixStream::connect(path)?;
        socket.set_read_timeout(Some(Duration::from_secs(5)))?;
        socket.set_write_timeout(Some(Duration::from_secs(5)))?;
        let (fd, wake_fd, client_wake_fd, welcome) = receive_welcome_fds(&socket)?;
        let map = Mapping::map(fd)?;
        socket.set_nonblocking(true)?;
        Ok(Self {
            map,
            socket,
            wake_fd,
            client_wake_fd,
            welcome,
            leased: [false; SLOTS],
            next_slot: 0,
            control_poisoned: false,
        })
    }

    pub(crate) fn client_wake_fd(&self) -> RawFd {
        self.client_wake_fd.as_raw_fd()
    }

    pub(crate) fn enter_client_wait(&self) {
        self.map.client_waiting().fetch_add(1, Ordering::SeqCst);
        fence(Ordering::SeqCst);
    }

    pub(crate) fn leave_client_wait(&self) {
        let _ = self
            .map
            .client_waiting()
            .try_update(Ordering::Release, Ordering::Relaxed, |v| {
                Some(v.saturating_sub(1))
            });
    }

    pub(crate) fn control_poisoned(&self) -> bool {
        self.control_poisoned
    }

    pub fn alive(&mut self) -> Result<()> {
        let mut byte = [0u8];
        #[cfg(target_os = "linux")]
        let flags = libc::MSG_PEEK | libc::MSG_DONTWAIT;
        #[cfg(not(target_os = "linux"))]
        let flags = libc::MSG_PEEK | libc::MSG_DONTWAIT;
        // SAFETY: `byte` is a valid 1-byte buffer; MSG_PEEK never consumes pending control replies.
        let n = unsafe {
            libc::recv(
                self.socket.as_raw_fd(),
                byte.as_mut_ptr().cast(),
                byte.len(),
                flags,
            )
        };
        if n > 0 {
            return Ok(());
        }
        if n == 0 {
            return Err(Error::Disconnected);
        }
        let err = std::io::Error::last_os_error();
        if matches!(
            err.kind(),
            std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted
        ) {
            Ok(())
        } else {
            Err(Error::Disconnected)
        }
    }

    /// Register a shared-memory FD with the daemon for direct local/remote RDMA access.
    pub fn register_mr(
        &mut self,
        fd: RawFd,
        len: usize,
        access: AccessFlags,
    ) -> Result<(u64, u64)> {
        self.send_reg_mr_cmd(CTRL_REG_MR, fd, len, access)
    }

    /// Register a `dma-buf` FD with the daemon for direct RDMA access with CPU sync bracketing.
    pub fn register_dmabuf_mr(
        &mut self,
        fd: RawFd,
        len: usize,
        access: AccessFlags,
    ) -> Result<(u64, u64)> {
        self.send_reg_mr_cmd(CTRL_REG_DMABUF_MR, fd, len, access)
    }

    pub(super) fn send_reg_mr_cmd(
        &mut self,
        cmd: u32,
        fd: RawFd,
        len: usize,
        access: AccessFlags,
    ) -> Result<(u64, u64)> {
        if self.control_poisoned {
            return Err(Error::Disconnected);
        }
        let mut req = [0u8; CTRL_MSG_BYTES];
        req[0..4].copy_from_slice(&cmd.to_le_bytes());
        req[4..8].copy_from_slice(&access.bits().to_le_bytes());
        req[8..16].copy_from_slice(&(len as u64).to_le_bytes());

        self.socket.set_nonblocking(false)?;
        self.socket.set_read_timeout(Some(Duration::from_secs(5)))?;
        self.socket
            .set_write_timeout(Some(Duration::from_secs(5)))?;
        let res = (|| -> Result<ControlReply> {
            send_bytes_with_fd(&self.socket, &req, fd)?;
            let mut reply = [0u8; CTRL_MSG_BYTES];
            self.socket.read_exact(&mut reply)?;
            Ok(ControlReply::decode(&reply))
        })();
        let _ = self.socket.set_nonblocking(true);
        let reply = match res {
            Ok(r) => r,
            Err(e) => {
                self.control_poisoned = true;
                return Err(e);
            }
        };
        if reply.status != STATUS_OK {
            return Err(match reply.status {
                STATUS_REMOTE_ACCESS_ERR => Error::AccessViolation,
                _ => Error::Exhausted,
            });
        }
        Ok((reply.mr_id, reply.rkey))
    }

    /// Deregister a previously registered shared-memory MR on the daemon.
    pub fn deregister_mr(&mut self, mr_id: u64) -> Result<()> {
        if self.control_poisoned {
            return Err(Error::Disconnected);
        }
        let mut req = [0u8; CTRL_MSG_BYTES];
        req[0..4].copy_from_slice(&CTRL_DEREG_MR.to_le_bytes());
        req[8..16].copy_from_slice(&mr_id.to_le_bytes());

        self.socket.set_nonblocking(false)?;
        self.socket.set_read_timeout(Some(Duration::from_secs(5)))?;
        self.socket
            .set_write_timeout(Some(Duration::from_secs(5)))?;
        let res = (|| -> Result<ControlReply> {
            self.socket.write_all(&req)?;
            let mut reply = [0u8; CTRL_MSG_BYTES];
            self.socket.read_exact(&mut reply)?;
            Ok(ControlReply::decode(&reply))
        })();
        let _ = self.socket.set_nonblocking(true);
        let reply = match res {
            Ok(r) => r,
            Err(e) => {
                self.control_poisoned = true;
                return Err(e);
            }
        };
        if reply.status != STATUS_OK {
            return Err(Error::Stale);
        }
        Ok(())
    }

    pub fn available(&self) -> usize {
        (0..SLOTS)
            .filter(|&i| {
                !self.leased[i]
                    && self
                        .map
                        .slot(i)
                        .is_ok_and(|s| s.state.load(Ordering::Acquire) == FREE)
            })
            .count()
    }

    pub fn post(&mut self, d: Descriptor, data: &[u8]) -> Result<Option<usize>> {
        d.validate()?;
        if data.len() > WINDOW {
            return Err(Error::Protocol("IPC payload exceeds window"));
        }
        if matches!(d.op, OP_SEND | OP_RDMA_WRITE)
            && d.local_mr_id == 0
            && data.len() != d.length as usize
        {
            return Err(Error::Protocol("IPC payload length mismatch"));
        }
        if d.local_mr_id != 0 && !data.is_empty() {
            return Err(Error::Protocol("unexpected inline payload with shared MR"));
        }
        for step in 0..SLOTS {
            let i = (self.next_slot + step) & (SLOTS - 1);
            if self.leased[i] {
                continue;
            }
            let s = self.map.slot(i)?;
            if s.state.load(Ordering::Acquire) != FREE {
                continue;
            }
            // Single-owner client (&mut self, !Sync) exclusively claims FREE slots; the daemon
            // only transitions POSTED/BUSY/CONSUMED slots and never mutates FREE.
            s.state.store(7, Ordering::Relaxed);
            self.leased[i] = true;
            self.next_slot = (i + 1) & (SLOTS - 1);
            write_descriptor(s, d);
            // SAFETY: WRITING (7) is exclusively owned by this client; data is bounded.
            unsafe {
                std::ptr::copy_nonoverlapping(data.as_ptr(), s.data.get().cast::<u8>(), data.len());
            }
            s.state.store(POSTED, Ordering::Release);
            self.map.posted_mask().fetch_or(1u64 << i, Ordering::SeqCst);
            if self.map.daemon_sleeping().load(Ordering::SeqCst) != 0 {
                usb4_stream_hal::os::wake_fd(self.wake_fd.as_raw_fd());
            }
            return Ok(Some(i));
        }
        Ok(None)
    }

    pub fn state(&self, i: usize) -> Result<u32> {
        if !self.leased.get(i).copied().unwrap_or(false) {
            return Err(Error::Stale);
        }
        Ok(self.map.slot(i)?.state.load(Ordering::Acquire))
    }

    pub fn response(&self, i: usize) -> Result<Descriptor> {
        if !matches!(self.state(i)?, READY | COMPLETE | FAILED) {
            return Err(Error::Protocol("response not published"));
        }
        Ok(descriptor(self.map.slot(i)?))
    }

    /// Borrow the published bytes until this client consumes the receive window.
    pub fn ready_payload(&self, i: usize) -> Result<(&[u8], Descriptor)> {
        if self.state(i)? != READY {
            return Err(Error::Protocol("payload not ready"));
        }
        self.payload(i)
    }

    pub fn read_payload(&self, i: usize, out: &mut [u8]) -> Result<Descriptor> {
        let (payload, d) = self.ready_payload(i)?;
        Self::copy_payload(payload, d, out)
    }

    pub fn read_completed_stats(&self, i: usize, out: &mut [u8]) -> Result<Descriptor> {
        if self.state(i)? != COMPLETE || descriptor(self.map.slot(i)?).op != OP_STATS {
            return Err(Error::Protocol("stats not complete"));
        }
        let (payload, d) = self.payload(i)?;
        Self::copy_payload(payload, d, out)
    }

    pub(super) fn copy_payload(
        payload: &[u8],
        d: Descriptor,
        out: &mut [u8],
    ) -> Result<Descriptor> {
        if out.len() < payload.len() {
            return Err(Error::Protocol("receive capacity"));
        }
        out[..payload.len()].copy_from_slice(payload);
        Ok(d)
    }

    pub(super) fn payload(&self, i: usize) -> Result<(&[u8], Descriptor)> {
        let s = self.map.slot(i)?;
        let d = descriptor(s);
        d.validate()?;
        // SAFETY: both callers acquire the state publishing initialized bytes.
        // This borrow prevents consuming or finishing the slot. The server
        // leaves client-owned slots unchanged, including during failure.
        let payload = unsafe { &(&*s.data.get())[..d.length as usize] };
        Ok((payload, d))
    }

    /// Borrow the published bytes until this client finishes a completed inline slot.
    pub fn completed_payload(&self, i: usize) -> Result<(&[u8], Descriptor)> {
        if !matches!(self.state(i)?, COMPLETE | FAILED) {
            return Err(Error::Protocol("payload not complete"));
        }
        self.payload(i)
    }

    pub fn consume(&mut self, i: usize) -> Result<()> {
        if self.state(i)? != READY {
            return Err(Error::Protocol("consume state"));
        }
        self.map.slot(i)?.state.store(CONSUMED, Ordering::Release);
        self.map.doorbell().fetch_add(1, Ordering::SeqCst);
        if self.map.daemon_sleeping().load(Ordering::SeqCst) != 0 {
            usb4_stream_hal::os::wake_fd(self.wake_fd.as_raw_fd());
        }
        Ok(())
    }

    pub fn finish(&mut self, i: usize) -> Result<Descriptor> {
        if !matches!(self.state(i)?, COMPLETE | FAILED) {
            return Err(Error::Protocol("request still active"));
        }
        let s = self.map.slot(i)?;
        let d = descriptor(s);
        s.state.store(FREE, Ordering::Release);
        self.leased[i] = false;
        Ok(d)
    }

    /// Copy inline completion payload (if `state == COMPLETE` and `FLAG_IPC_INLINE_READY`)
    /// and release the slot with a single acquire read of `slot.state`.
    pub(crate) fn finish_with_inline(
        &mut self,
        i: usize,
        state: u32,
        dst_addr: Option<usize>,
        expected_len: Option<usize>,
        cursor: &mut usize,
        max_len: usize,
    ) -> Result<Descriptor> {
        if !matches!(state, COMPLETE | FAILED) {
            return Err(Error::Protocol("request still active"));
        }
        if !self.leased.get(i).copied().unwrap_or(false) {
            return Err(Error::Stale);
        }
        let s = self.map.slot(i)?;
        let d = descriptor(s);
        if state == COMPLETE
            && (d.flags & FLAG_IPC_INLINE_READY) != 0
            && let Some(addr) = dst_addr
        {
            d.validate()?;
            let n = d.length as usize;
            if let Some(win) = expected_len
                && n != win
            {
                s.state.store(FREE, Ordering::Release);
                self.leased[i] = false;
                return Err(Error::Protocol("RDMA read inline payload length mismatch"));
            }
            if cursor.checked_add(n).is_none_or(|e| e > max_len) {
                return Err(Error::Protocol("recv overflow"));
            }
            if n > 0 {
                // SAFETY: caller acquired `COMPLETE` above, `dst_addr` stays writable until
                // completion, and the application buffer is disjoint from the IPC arena.
                unsafe {
                    std::ptr::copy_nonoverlapping(
                        s.data.get().cast::<u8>(),
                        (addr as *mut u8).add(*cursor),
                        n,
                    );
                }
                *cursor += n;
            }
        }
        s.state.store(FREE, Ordering::Release);
        self.leased[i] = false;
        Ok(d)
    }
}
