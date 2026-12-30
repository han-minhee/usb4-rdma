use super::super::fd_pass::*;
use super::super::*;
use crate::rdma::AccessFlags;
use std::{
    collections::VecDeque,
    io::Write,
    mem::zeroed,
    os::{
        fd::{AsRawFd, OwnedFd, RawFd},
        unix::net::UnixStream,
    },
    sync::atomic::{Ordering, fence},
};

pub struct ServerClient {
    pub(super) map: Mapping,
    pub(super) socket: UnixStream,
    pub(super) wake_fd: OwnedFd,
    pub(super) client_wake_fd: OwnedFd,
    pub namespace: u64,
    pub(super) seen_doorbell: u64,
    pub(super) claimed_len: [u32; SLOTS],
    pub(super) ctrl_rx: [u8; CTRL_MSG_BYTES],
    pub(super) ctrl_rx_len: usize,
    pub(super) ctrl_rx_fd: Option<OwnedFd>,
    pub(super) ctrl_tx: VecDeque<[u8; CTRL_MSG_BYTES]>,
    pub(super) ctrl_tx_off: usize,
}

impl ServerClient {
    pub(super) fn wake_client_if_waiting(&self) {
        fence(Ordering::SeqCst);
        if self.map.client_waiting().load(Ordering::Relaxed) != 0 {
            usb4_stream_hal::os::wake_fd(self.client_wake_fd.as_raw_fd());
        }
    }
    pub fn raw_fd(&self) -> RawFd {
        self.socket.as_raw_fd()
    }

    pub fn wake_fd(&self) -> RawFd {
        self.wake_fd.as_raw_fd()
    }

    pub fn has_pending_control_tx(&self) -> bool {
        !self.ctrl_tx.is_empty()
    }

    pub fn set_daemon_sleeping(&self, sleeping: bool) {
        self.map
            .daemon_sleeping()
            .store(u32::from(sleeping), Ordering::SeqCst);
    }

    pub fn drain_wake(&self) {
        usb4_stream_hal::os::drain_fd(self.wake_fd.as_raw_fd());
    }

    pub fn has_doorbell(&self) -> bool {
        self.map.posted_mask().load(Ordering::SeqCst) != 0
            || self.map.doorbell().load(Ordering::SeqCst) != self.seen_doorbell
    }

    /// Atomically claim and clear the bitmask of newly posted IPC slots.
    pub fn take_posted_mask(&mut self) -> u64 {
        if self.map.posted_mask().load(Ordering::Relaxed) == 0 {
            0
        } else {
            self.map.posted_mask().swap(0, Ordering::AcqRel)
        }
    }

    /// Returns true once whenever the client has published new slot activity.
    pub fn poll_doorbell(&mut self) -> bool {
        let current = self.map.doorbell().load(Ordering::Acquire);
        if current != self.seen_doorbell {
            self.seen_doorbell = current;
            true
        } else {
            false
        }
    }

    /// Non-blocking check for client liveness and incoming control-plane MR requests.
    pub fn poll_control(&mut self) -> Result<ControlEvent> {
        let mut iov = libc::iovec {
            iov_base: self.ctrl_rx[self.ctrl_rx_len..].as_mut_ptr().cast(),
            iov_len: CTRL_MSG_BYTES - self.ctrl_rx_len,
        };
        let mut control = [0usize; 16];
        // SAFETY: zero is valid initial msghdr state.
        let mut msg: libc::msghdr = unsafe { zeroed() };
        msg.msg_iov = &mut iov;
        msg.msg_iovlen = 1;
        msg.msg_control = control.as_mut_ptr().cast();
        msg.msg_controllen = size_of_val(&control) as _;

        #[cfg(target_os = "linux")]
        let recv_flags = libc::MSG_CMSG_CLOEXEC;
        #[cfg(not(target_os = "linux"))]
        let recv_flags = 0;

        // SAFETY: buffers have valid sizes and remain live during nonblocking recvmsg.
        let n = unsafe { libc::recvmsg(self.socket.as_raw_fd(), &mut msg, recv_flags) };
        if n < 0 {
            let err = std::io::Error::last_os_error();
            return match err.kind() {
                std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted => {
                    Ok(ControlEvent::None)
                }
                _ => Ok(ControlEvent::Disconnected),
            };
        }
        if n == 0 {
            return Ok(ControlEvent::Disconnected);
        }

        // Wrap every received SCM_RIGHTS descriptor immediately so malformed messages cannot leak FDs.
        let fds = drain_cmsg_fds(&msg);
        if msg.msg_flags & (libc::MSG_TRUNC | libc::MSG_CTRUNC) != 0 {
            return Ok(ControlEvent::Disconnected);
        }
        if fds.len() > 1 || (fds.len() == 1 && self.ctrl_rx_fd.is_some()) {
            return Ok(ControlEvent::Disconnected);
        }
        if let Some(fd) = fds.into_iter().next() {
            self.ctrl_rx_fd = Some(fd);
        }

        self.ctrl_rx_len += n as usize;
        if self.ctrl_rx_len < CTRL_MSG_BYTES {
            return Ok(ControlEvent::None);
        }
        self.ctrl_rx_len = 0;
        let buf = self.ctrl_rx;
        let received_fd = self.ctrl_rx_fd.take();

        let cmd = u32::from_le_bytes(buf[0..4].try_into().unwrap());
        let arg1 = u32::from_le_bytes(buf[4..8].try_into().unwrap());
        let arg2 = u64::from_le_bytes(buf[8..16].try_into().unwrap());
        match cmd {
            CTRL_REG_MR | CTRL_REG_DMABUF_MR => {
                let Some(fd) = received_fd else {
                    return Ok(ControlEvent::Disconnected);
                };
                let Ok(access) = AccessFlags::from_bits(arg1) else {
                    return Ok(ControlEvent::Disconnected);
                };
                let Ok(len) = usize::try_from(arg2) else {
                    return Ok(ControlEvent::Disconnected);
                };
                if cmd == CTRL_REG_DMABUF_MR {
                    Ok(ControlEvent::RegDmabufMr { fd, len, access })
                } else {
                    Ok(ControlEvent::RegMr { fd, len, access })
                }
            }
            CTRL_DEREG_MR => Ok(ControlEvent::DeregMr { mr_id: arg2 }),
            _ => Ok(ControlEvent::Disconnected),
        }
    }

    pub fn flush_control_replies(&mut self) -> Result<()> {
        while let Some(front) = self.ctrl_tx.front() {
            match self.socket.write(&front[self.ctrl_tx_off..]) {
                Ok(0) => return Err(Error::Disconnected),
                Ok(n) => {
                    self.ctrl_tx_off += n;
                    if self.ctrl_tx_off == CTRL_MSG_BYTES {
                        self.ctrl_tx.pop_front();
                        self.ctrl_tx_off = 0;
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }

    pub fn reply_control(&mut self, reply: ControlReply) -> Result<()> {
        if self.ctrl_tx.len() >= 128 {
            return Err(Error::Disconnected);
        }
        self.ctrl_tx.push_back(reply.encode());
        self.flush_control_replies()
    }

    /// Read one wire fragment while the complete send window remains BUSY.
    pub fn read_range(&self, i: usize, offset: usize, out: &mut [u8]) -> Result<()> {
        if self.state(i)? != BUSY {
            return Err(Error::Protocol("server ownership"));
        }
        let s = self.map.slot(i)?;
        let claimed_len = self.claimed_len[i] as usize;
        let end = offset.checked_add(out.len()).ok_or(Error::Exhausted)?;
        if end > claimed_len || end > WINDOW {
            return Err(Error::Protocol("send window range"));
        }
        // SAFETY: BUSY belongs exclusively to the server; `claimed_len` was validated at claim()
        // without re-reading untrusted SHM descriptor bytes; raw copy avoids `&[u8]` over SHM.
        unsafe {
            std::ptr::copy(
                s.data.get().cast::<u8>().add(offset),
                out.as_mut_ptr(),
                out.len(),
            );
        }
        Ok(())
    }

    /// Stage a received fragment without publishing a partially filled window.
    pub fn write_range(&self, i: usize, offset: usize, data: &[u8]) -> Result<()> {
        if self.state(i)? != BUSY {
            return Err(Error::Protocol("server ownership"));
        }
        let end = offset.checked_add(data.len()).ok_or(Error::Exhausted)?;
        if end > WINDOW {
            return Err(Error::Protocol("receive window range"));
        }
        let s = self.map.slot(i)?;
        // SAFETY: BUSY gives this endpoint exclusive payload access; raw copy avoids `&mut [u8]` over SHM.
        unsafe {
            std::ptr::copy(
                data.as_ptr(),
                s.data.get().cast::<u8>().add(offset),
                data.len(),
            );
        }
        Ok(())
    }

    pub fn state(&self, i: usize) -> Result<u32> {
        Ok(self.map.slot(i)?.state.load(Ordering::Acquire))
    }

    pub fn claim(&mut self, i: usize) -> Result<Option<Descriptor>> {
        let s = self.map.slot(i)?;
        if s.state.load(Ordering::Relaxed) != POSTED {
            return Ok(None);
        }
        if s.state
            .compare_exchange(POSTED, BUSY, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            return Ok(None);
        }
        let d = descriptor(s);
        if let Err(e) = d.validate() {
            let err_d = Descriptor {
                status: STATUS_GENERAL_ERR,
                ..Default::default()
            };
            write_descriptor(s, err_d);
            s.state.store(FAILED, Ordering::Release);
            self.wake_client_if_waiting();
            return Err(e);
        }
        self.claimed_len[i] = d.length;
        Ok(Some(d))
    }

    pub fn read_payload(&self, i: usize, out: &mut [u8]) -> Result<Descriptor> {
        if self.state(i)? != BUSY {
            return Err(Error::Protocol("server ownership"));
        }
        let s = self.map.slot(i)?;
        let d = descriptor(s);
        let len = self.claimed_len[i] as usize;
        if len > WINDOW || out.len() < len {
            return Err(Error::Protocol("copy capacity"));
        }
        // SAFETY: BUSY is owned by server; raw copy uses validated `claimed_len`.
        unsafe {
            std::ptr::copy(s.data.get().cast::<u8>(), out.as_mut_ptr(), len);
        }
        Ok(d)
    }

    pub fn publish(&mut self, i: usize, d: Descriptor, data: &[u8], state: u32) -> Result<()> {
        if !matches!(self.state(i)?, BUSY | CONSUMED)
            || !matches!(state, READY | COMPLETE | FAILED | BUSY)
        {
            return Err(Error::Protocol("server publication state"));
        }
        d.validate()?;
        if data.len() > WINDOW {
            return Err(Error::Protocol("server payload"));
        }
        let s = self.map.slot(i)?;
        write_descriptor(s, d);
        // SAFETY: server exclusively owns BUSY/CONSUMED; raw copy avoids `&mut [u8]` over SHM.
        unsafe {
            std::ptr::copy(data.as_ptr(), s.data.get().cast::<u8>(), data.len());
        }
        s.state.store(state, Ordering::Release);
        if state != BUSY {
            self.wake_client_if_waiting();
        }
        Ok(())
    }

    pub fn consumed(&self, i: usize) -> Result<Option<Descriptor>> {
        Ok(if self.state(i)? == CONSUMED {
            Some(descriptor(self.map.slot(i)?))
        } else {
            None
        })
    }

    pub fn fail_all(&mut self, status: i32) {
        for i in 0..SLOTS {
            if let Ok(s) = self.map.slot(i) {
                let state = s.state.load(Ordering::Acquire);
                let owned = if state == POSTED {
                    s.state
                        .compare_exchange(POSTED, BUSY, Ordering::Acquire, Ordering::Relaxed)
                        .is_ok()
                } else {
                    matches!(state, BUSY | CONSUMED)
                };
                if owned {
                    let mut d = descriptor(s);
                    d.status = status;
                    write_descriptor(s, d);
                    s.state.store(FAILED, Ordering::Release);
                }
            }
        }
        self.wake_client_if_waiting();
    }
}
