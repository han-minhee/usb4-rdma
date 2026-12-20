use super::*;
use crate::rdma::AccessFlags;
use std::{
    cell::{Cell, UnsafeCell},
    collections::VecDeque,
    fs::File,
    io::{Read, Write},
    marker::PhantomData,
    mem::{size_of, zeroed},
    os::{
        fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
        unix::{
            fs::PermissionsExt,
            net::{UnixListener, UnixStream},
        },
    },
    path::{Path, PathBuf},
    ptr::NonNull,
    sync::atomic::{AtomicU32, AtomicU64, Ordering, fence},
    time::Duration,
};

const IPC_MAGIC: [u8; 4] = *b"U4IP";
const IPC_VERSION: u32 = 2;

const CTRL_REG_MR: u32 = 1;
const CTRL_DEREG_MR: u32 = 2;
const CTRL_REG_DMABUF_MR: u32 = 3;
const CTRL_MSG_BYTES: usize = 24;

/// Cache-aligned IPC wakeup header: `doorbell` notifies `READY -> CONSUMED` client updates;
/// `posted_mask` bit `i` announces a newly `POSTED` slot `i` without a 64-slot scan.
#[repr(C, align(64))]
struct ArenaHeader {
    doorbell: AtomicU64,
    posted_mask: AtomicU64,
    daemon_sleeping: AtomicU32,
    client_waiting: AtomicU32,
    _pad: [u8; 40],
}

const _: () = assert!(size_of::<ArenaHeader>() == 64);

#[repr(C, align(64))]
struct Slot {
    state: AtomicU32,
    padding: [u8; 60],
    desc: UnsafeCell<Descriptor>,
    desc_pad: [u8; 24],
    data: UnsafeCell<[u8; WINDOW]>,
}

#[repr(C)]
struct Arena {
    header: ArenaHeader,
    slots: [Slot; SLOTS],
}

const MAP_BYTES: usize = size_of::<Arena>();

struct Mapping {
    ptr: NonNull<Arena>,
    _fd: OwnedFd,
    _single_owner: PhantomData<Cell<()>>,
}

// SAFETY: a mapping is moved between threads, never shared concurrently; each
// process has one serialized endpoint and state transitions transfer slot ownership.
unsafe impl Send for Mapping {}

impl Mapping {
    fn new() -> Result<Self> {
        let fd = usb4_stream_hal::os::create_shared_mem_fd(c"u4rd-ipc-v2", MAP_BYTES)?;
        Self::map(fd)
    }

    fn map(fd: OwnedFd) -> Result<Self> {
        let file = File::from(fd);
        if file.metadata()?.len() != MAP_BYTES as u64 {
            return Err(Error::Protocol("arena size"));
        }
        let fd = OwnedFd::from(file);
        // SAFETY: FD length was checked; mapping is shared, read/write, and owned until Drop.
        let p = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                MAP_BYTES,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                fd.as_raw_fd(),
                0,
            )
        };
        if p == libc::MAP_FAILED {
            return Err(std::io::Error::last_os_error().into());
        }
        #[cfg(target_os = "linux")]
        if MAP_BYTES >= 2 * 1024 * 1024 {
            // SAFETY: `p` is a valid shared mmap of `MAP_BYTES` bytes; MADV_HUGEPAGE is advisory.
            unsafe {
                let _ = libc::madvise(p, MAP_BYTES, libc::MADV_HUGEPAGE);
            }
        }
        let ptr = NonNull::new(p.cast::<Arena>()).ok_or(Error::Exhausted)?;
        Ok(Self {
            ptr,
            _fd: fd,
            _single_owner: PhantomData,
        })
    }

    fn doorbell(&self) -> &AtomicU64 {
        // SAFETY: mmap is page-aligned and starts with a zero-initialized cache-aligned ArenaHeader.
        unsafe { &(*self.ptr.as_ptr()).header.doorbell }
    }

    fn posted_mask(&self) -> &AtomicU64 {
        // SAFETY: mmap is page-aligned and ArenaHeader begins with zero-initialized atomic fields.
        unsafe { &(*self.ptr.as_ptr()).header.posted_mask }
    }

    fn daemon_sleeping(&self) -> &AtomicU32 {
        // SAFETY: mmap is page-aligned and ArenaHeader begins with zero-initialized atomic fields.
        unsafe { &(*self.ptr.as_ptr()).header.daemon_sleeping }
    }

    fn client_waiting(&self) -> &AtomicU32 {
        // SAFETY: mmap is page-aligned and ArenaHeader begins with zero-initialized atomic fields.
        unsafe { &(*self.ptr.as_ptr()).header.client_waiting }
    }

    fn slot(&self, i: usize) -> Result<&Slot> {
        if i >= SLOTS {
            return Err(Error::Stale);
        }
        // SAFETY: mmap is page-aligned and contains SLOTS zero-initialized valid
        // Slot representations. Atomic state is zero/FREE on creation.
        Ok(unsafe { &(*self.ptr.as_ptr()).slots[i] })
    }
}

impl Drop for Mapping {
    fn drop(&mut self) {
        // SAFETY: this exact mapping is owned and no reference escapes the endpoint.
        unsafe {
            libc::munmap(self.ptr.as_ptr().cast(), MAP_BYTES);
        }
    }
}

fn descriptor(slot: &Slot) -> Descriptor {
    // SAFETY: caller holds the ownership state for descriptor reads; its peer
    // cannot write again until a release transition transfers ownership back.
    unsafe { *slot.desc.get() }
}

fn write_descriptor(slot: &Slot, d: Descriptor) {
    // SAFETY: caller owns the slot in WRITING/BUSY/CONSUMED state exclusively.
    unsafe {
        *slot.desc.get() = d;
    }
}

#[derive(Debug)]
#[non_exhaustive]
pub enum ControlEvent {
    None,
    Disconnected,
    RegMr {
        fd: OwnedFd,
        len: usize,
        access: AccessFlags,
    },
    RegDmabufMr {
        fd: OwnedFd,
        len: usize,
        access: AccessFlags,
    },
    DeregMr {
        mr_id: u64,
    },
}

#[derive(Clone, Copy, Debug)]
pub struct ControlReply {
    pub status: i32,
    pub mr_id: u64,
    pub rkey: u64,
}

impl ControlReply {
    fn encode(self) -> [u8; CTRL_MSG_BYTES] {
        let mut b = [0u8; CTRL_MSG_BYTES];
        b[0..4].copy_from_slice(&self.status.to_le_bytes());
        b[8..16].copy_from_slice(&self.mr_id.to_le_bytes());
        b[16..24].copy_from_slice(&self.rkey.to_le_bytes());
        b
    }

    fn decode(b: &[u8; CTRL_MSG_BYTES]) -> Self {
        Self {
            status: i32::from_le_bytes(b[0..4].try_into().unwrap()),
            mr_id: u64::from_le_bytes(b[8..16].try_into().unwrap()),
            rkey: u64::from_le_bytes(b[16..24].try_into().unwrap()),
        }
    }
}

pub struct Client {
    map: Mapping,
    socket: UnixStream,
    wake_fd: OwnedFd,
    client_wake_fd: OwnedFd,
    pub welcome: Welcome,
    leased: [bool; SLOTS],
    next_slot: usize,
    control_poisoned: bool,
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

    fn send_reg_mr_cmd(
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
            if s.state.load(Ordering::Relaxed) != FREE {
                continue;
            }
            if s.state
                .compare_exchange(FREE, 7, Ordering::Acquire, Ordering::Relaxed)
                .is_err()
            {
                continue;
            }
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

    fn copy_payload(payload: &[u8], d: Descriptor, out: &mut [u8]) -> Result<Descriptor> {
        if out.len() < payload.len() {
            return Err(Error::Protocol("receive capacity"));
        }
        out[..payload.len()].copy_from_slice(payload);
        Ok(d)
    }

    fn payload(&self, i: usize) -> Result<(&[u8], Descriptor)> {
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
}

pub struct ServerClient {
    map: Mapping,
    socket: UnixStream,
    wake_fd: OwnedFd,
    client_wake_fd: OwnedFd,
    pub namespace: u64,
    seen_doorbell: u64,
    claimed_len: [u32; SLOTS],
    ctrl_rx: [u8; CTRL_MSG_BYTES],
    ctrl_rx_len: usize,
    ctrl_rx_fd: Option<OwnedFd>,
    ctrl_tx: VecDeque<[u8; CTRL_MSG_BYTES]>,
    ctrl_tx_off: usize,
}

impl ServerClient {
    fn wake_client_if_waiting(&self) {
        fence(Ordering::SeqCst);
        if self.map.client_waiting().load(Ordering::SeqCst) != 0 {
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

pub struct Server {
    listener: UnixListener,
    _lock: File,
    path: PathBuf,
    identity: (u64, u64),
    welcome: Welcome,
    next: AtomicU64,
}

impl Drop for Server {
    fn drop(&mut self) {
        use std::os::unix::fs::MetadataExt;
        if let Ok(m) = std::fs::symlink_metadata(&self.path)
            && (m.dev(), m.ino()) == self.identity
        {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

impl Server {
    pub fn raw_fd(&self) -> RawFd {
        self.listener.as_raw_fd()
    }

    pub fn bind(path: &Path, welcome: Welcome) -> Result<Self> {
        if let Some(p) = path.parent()
            && !p.as_os_str().is_empty()
        {
            use std::os::unix::fs::DirBuilderExt;
            std::fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(p)?;
            // Verify private runtime directories aren't symlinks or owned by another user.
            if p.starts_with("/tmp") {
                use std::os::unix::fs::MetadataExt;
                let meta = std::fs::symlink_metadata(p)?;
                // SAFETY: geteuid takes no arguments and has no side effects.
                let euid = unsafe { libc::geteuid() };
                if !meta.file_type().is_dir()
                    || meta.uid() != euid
                    || (meta.permissions().mode() & 0o077) != 0
                {
                    return Err(Error::Protocol(
                        "IPC socket directory must be owned by current user with mode 0700",
                    ));
                }
            }
        }
        use std::os::unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt};
        let mut lock_path = path.as_os_str().to_os_string();
        lock_path.push(".lock");
        let mut lock = std::fs::OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(lock_path)?;
        // SAFETY: live owned lock FD; nonblocking advisory lock has no pointers.
        if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        if let Ok(metadata) = std::fs::symlink_metadata(path) {
            if !metadata.file_type().is_socket() {
                return Err(Error::Protocol("IPC path is not a socket"));
            }
            match UnixStream::connect(path) {
                Err(e) if e.kind() == std::io::ErrorKind::ConnectionRefused => {
                    std::fs::remove_file(path)?
                }
                _ => return Err(Error::Protocol("IPC socket is already owned")),
            }
        }
        let length = lock.metadata()?.len();
        if length > 65528 || length % 8 != 0 {
            return Err(Error::Protocol("IPC epoch journal invalid/full"));
        }
        let mut epochs = Vec::with_capacity(length as usize);
        lock.read_to_end(&mut epochs)?;
        if epochs
            .as_chunks::<8>()
            .0
            .iter()
            .any(|b| u64::from_le_bytes(*b) == welcome.epoch)
        {
            return Err(Error::Protocol("job epoch already used at IPC socket"));
        }
        lock.write_all(&welcome.epoch.to_le_bytes())?;
        lock.sync_all()?;
        if let Some(parent) = path.parent() {
            let _ = File::open(parent).and_then(|d| d.sync_all());
        }
        let listener = UnixListener::bind(path)?;
        let metadata = std::fs::symlink_metadata(path)?;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
        listener.set_nonblocking(true)?;
        Ok(Self {
            listener,
            _lock: lock,
            path: path.to_path_buf(),
            identity: (metadata.dev(), metadata.ino()),
            welcome,
            next: AtomicU64::new(1),
        })
    }

    pub fn accept(&self) -> Result<Option<ServerClient>> {
        let (socket, _) = match self.listener.accept() {
            Ok(v) => v,
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        Ok(self.accept_client(socket).ok())
    }

    fn accept_client(&self, socket: UnixStream) -> Result<ServerClient> {
        let uid = usb4_stream_hal::os::peer_uid(socket.as_raw_fd())?;
        // SAFETY: geteuid takes no arguments and has no memory effects.
        if uid != unsafe { libc::geteuid() } {
            return Err(Error::Protocol("IPC peer UID"));
        }
        socket.set_write_timeout(Some(Duration::from_secs(3)))?;
        let map = Mapping::new()?;
        let (wake_fd, client_send_wake) =
            usb4_stream_hal::os::WakeChannel::new()?.into_split_fds()?;
        let (client_recv_wake, client_wake_fd) =
            usb4_stream_hal::os::WakeChannel::new()?.into_split_fds()?;
        let mut welcome = self.welcome;
        welcome.client = self.next.fetch_add(1, Ordering::Relaxed);
        if welcome.client > u32::MAX as u64 {
            return Err(Error::Exhausted);
        }
        let b = welcome_bytes(welcome);
        send_bytes_with_three_fds(
            &socket,
            &b,
            [
                map._fd.as_raw_fd(),
                client_send_wake.as_raw_fd(),
                client_recv_wake.as_raw_fd(),
            ],
        )?;
        drop(client_send_wake);
        drop(client_recv_wake);
        socket.set_nonblocking(true)?;
        Ok(ServerClient {
            map,
            socket,
            wake_fd,
            client_wake_fd,
            namespace: welcome.client,
            seen_doorbell: 0,
            claimed_len: [0; SLOTS],
            ctrl_rx: [0; CTRL_MSG_BYTES],
            ctrl_rx_len: 0,
            ctrl_rx_fd: None,
            ctrl_tx: VecDeque::new(),
            ctrl_tx_off: 0,
        })
    }
}

pub(crate) fn wait_fd_poll(fd: RawFd, timeout: Duration) -> Result<bool> {
    let mut pfd = [libc::pollfd {
        fd,
        events: libc::POLLIN,
        revents: 0,
    }];
    let ready = usb4_stream_hal::os::wait_fds(&mut pfd, timeout)?;
    if ready > 0 && (pfd[0].revents & libc::POLLIN) != 0 {
        usb4_stream_hal::os::drain_fd(fd);
        return Ok(true);
    }
    Ok(false)
}

fn welcome_bytes(w: Welcome) -> [u8; 64] {
    let mut b = [0; 64];
    b[..4].copy_from_slice(&IPC_MAGIC);
    b[4..8].copy_from_slice(&IPC_VERSION.to_le_bytes());
    b[8..12].copy_from_slice(&w.node.to_le_bytes());
    b[12..16].copy_from_slice(&(SLOTS as u32).to_le_bytes());
    b[16..24].copy_from_slice(&w.epoch.to_le_bytes());
    b[24..56].copy_from_slice(&w.digest);
    b[56..64].copy_from_slice(&w.client.to_le_bytes());
    b
}

fn drain_cmsg_fds(msg: &libc::msghdr) -> Vec<OwnedFd> {
    let mut fds = Vec::new();
    // SAFETY: `msg` was populated by recvmsg with an aligned ancillary buffer.
    let mut c = unsafe { libc::CMSG_FIRSTHDR(msg) };
    while !c.is_null() {
        // SAFETY: `c` is a valid aligned cmsghdr inside `msg.msg_control`.
        unsafe {
            let hdr_len = libc::CMSG_LEN(0) as usize;
            if (*c).cmsg_level == libc::SOL_SOCKET
                && (*c).cmsg_type == libc::SCM_RIGHTS
                && ((*c).cmsg_len as usize) >= hdr_len
            {
                let data_len = (*c).cmsg_len as usize - hdr_len;
                let count = data_len / size_of::<RawFd>();
                let data_ptr = libc::CMSG_DATA(c);
                for idx in 0..count {
                    let raw =
                        std::ptr::read_unaligned(data_ptr.add(idx * size_of::<RawFd>()).cast());
                    if raw >= 0 {
                        let fd = OwnedFd::from_raw_fd(raw);
                        let _ = libc::fcntl(fd.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC);
                        fds.push(fd);
                    }
                }
            }
            c = libc::CMSG_NXTHDR(msg, c);
        }
    }
    fds
}

fn send_bytes_with_fd(socket: &UnixStream, bytes: &[u8], fd: RawFd) -> Result<()> {
    let mut iov = libc::iovec {
        iov_base: bytes.as_ptr().cast_mut().cast(),
        iov_len: bytes.len(),
    };
    let mut control = [0usize; 8];
    // SAFETY: zero is the documented initialization for msghdr.
    let mut msg: libc::msghdr = unsafe { zeroed() };
    msg.msg_iov = &mut iov;
    msg.msg_iovlen = 1;
    msg.msg_control = control.as_mut_ptr().cast();
    // SAFETY: CMSG_SPACE is a size calculation for one RawFd.
    msg.msg_controllen = unsafe { libc::CMSG_SPACE(size_of::<RawFd>() as u32) } as _;
    let n = loop {
        // SAFETY: aligned control buffer has sufficient CMSG_SPACE; all pointers
        // remain live until sendmsg returns, and FD is borrowed only.
        let rc = unsafe {
            let c = libc::CMSG_FIRSTHDR(&msg);
            (*c).cmsg_level = libc::SOL_SOCKET;
            (*c).cmsg_type = libc::SCM_RIGHTS;
            (*c).cmsg_len = libc::CMSG_LEN(size_of::<RawFd>() as u32) as _;
            std::ptr::write_unaligned(libc::CMSG_DATA(c).cast::<RawFd>(), fd);
            libc::sendmsg(socket.as_raw_fd(), &msg, 0)
        };
        if rc < 0 && std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted {
            continue;
        }
        break rc;
    };
    if n < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    if (n as usize) < bytes.len() {
        let mut s = socket;
        s.write_all(&bytes[n as usize..])?;
    }
    Ok(())
}

fn send_bytes_with_three_fds(socket: &UnixStream, bytes: &[u8], fds: [RawFd; 3]) -> Result<()> {
    let mut iov = libc::iovec {
        iov_base: bytes.as_ptr().cast_mut().cast(),
        iov_len: bytes.len(),
    };
    let mut control = [0usize; 8];
    // SAFETY: zero is the documented initialization for msghdr.
    let mut msg: libc::msghdr = unsafe { zeroed() };
    msg.msg_iov = &mut iov;
    msg.msg_iovlen = 1;
    msg.msg_control = control.as_mut_ptr().cast();
    // SAFETY: CMSG_SPACE computes size for three RawFds.
    msg.msg_controllen = unsafe { libc::CMSG_SPACE(size_of::<[RawFd; 3]>() as u32) } as _;
    let n = loop {
        // SAFETY: aligned control buffer has sufficient CMSG_SPACE; pointers remain live.
        let rc = unsafe {
            let c = libc::CMSG_FIRSTHDR(&msg);
            (*c).cmsg_level = libc::SOL_SOCKET;
            (*c).cmsg_type = libc::SCM_RIGHTS;
            (*c).cmsg_len = libc::CMSG_LEN(size_of::<[RawFd; 3]>() as u32) as _;
            std::ptr::write_unaligned(libc::CMSG_DATA(c).cast::<[RawFd; 3]>(), fds);
            libc::sendmsg(socket.as_raw_fd(), &msg, 0)
        };
        if rc < 0 && std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted {
            continue;
        }
        break rc;
    };
    if n < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    if (n as usize) < bytes.len() {
        let mut s = socket;
        s.write_all(&bytes[n as usize..])?;
    }
    Ok(())
}

fn receive_welcome_fds(socket: &UnixStream) -> Result<(OwnedFd, OwnedFd, OwnedFd, Welcome)> {
    let mut b = [0u8; 64];
    let mut iov = libc::iovec {
        iov_base: b.as_mut_ptr().cast(),
        iov_len: b.len(),
    };
    let mut control = [0usize; 16];
    // SAFETY: zero is valid initial msghdr state.
    let mut msg: libc::msghdr = unsafe { zeroed() };
    msg.msg_iov = &mut iov;
    msg.msg_iovlen = 1;
    msg.msg_control = control.as_mut_ptr().cast();
    msg.msg_controllen = size_of_val(&control) as _;
    #[cfg(target_os = "linux")]
    let flags = libc::MSG_WAITALL | libc::MSG_CMSG_CLOEXEC;
    #[cfg(not(target_os = "linux"))]
    let flags = libc::MSG_WAITALL;
    let n = loop {
        // SAFETY: writable buffers have the specified lengths and remain alive.
        let rc = unsafe { libc::recvmsg(socket.as_raw_fd(), &mut msg, flags) };
        if rc < 0 && std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted {
            continue;
        }
        break rc;
    };
    if n < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    let mut fds = drain_cmsg_fds(&msg);
    if msg.msg_flags & (libc::MSG_TRUNC | libc::MSG_CTRUNC) != 0 {
        return Err(Error::Protocol("truncated IPC handshake"));
    }
    if fds.len() != 3 {
        return Err(Error::Protocol("missing arena FDs"));
    }
    let client_wake_fd = fds.pop().unwrap();
    let wake_fd = fds.pop().unwrap();
    let fd = fds.pop().unwrap();
    if (n as usize) < b.len() {
        let mut s = socket;
        s.read_exact(&mut b[n as usize..])?;
    }
    if b[..4] != IPC_MAGIC
        || b[4..8] != IPC_VERSION.to_le_bytes()
        || b[12..16] != (SLOTS as u32).to_le_bytes()
    {
        return Err(Error::Protocol("IPC version/layout"));
    }
    let w = Welcome {
        node: u32::from_le_bytes(b[8..12].try_into().unwrap()),
        epoch: u64::from_le_bytes(b[16..24].try_into().unwrap()),
        digest: b[24..56].try_into().unwrap(),
        client: u64::from_le_bytes(b[56..64].try_into().unwrap()),
    };
    Ok((fd, wake_fd, client_wake_fd, w))
}

#[cfg(test)]
mod tests {
    use super::mr::SharedRegion;
    use super::*;

    #[test]
    fn layout() {
        assert_eq!(size_of::<Descriptor>(), 104);
        assert_eq!(size_of::<Slot>(), 192 + WINDOW);
    }

    #[test]
    fn fd_passing_slot_ownership_and_mr_control() {
        let path = std::env::temp_dir().join(format!("u4rd-ipc-test-{}.sock", std::process::id()));
        let server = Server::bind(
            &path,
            Welcome {
                node: 7,
                epoch: 1,
                digest: [3; 32],
                client: 0,
            },
        )
        .unwrap();
        let (complete, allow_complete) = std::sync::mpsc::sync_channel(0);
        let worker = std::thread::spawn(move || {
            let mut s = loop {
                if let Some(s) = server.accept().unwrap() {
                    break s;
                }
                std::thread::yield_now();
            };
            let mut mapped_mr: Option<SharedRegion> = None;
            for _ in 0..200_000 {
                match s.poll_control().unwrap() {
                    ControlEvent::RegMr { fd, len, access } => {
                        let region = SharedRegion::map_fd(
                            fd,
                            len,
                            access.contains(AccessFlags::REMOTE_WRITE),
                        )
                        .unwrap();
                        region.write_range(0, b"daemon-wrote").unwrap();
                        mapped_mr = Some(region);
                        s.reply_control(ControlReply {
                            status: STATUS_OK,
                            mr_id: 1,
                            rkey: 0xABCD_1234,
                        })
                        .unwrap();
                    }
                    ControlEvent::DeregMr { mr_id } => {
                        assert_eq!(mr_id, 1);
                        mapped_mr = None;
                        s.reply_control(ControlReply {
                            status: STATUS_OK,
                            mr_id,
                            rkey: 0,
                        })
                        .unwrap();
                    }
                    ControlEvent::RegDmabufMr { .. } => {
                        panic!("unexpected dmabuf mr event in test")
                    }
                    ControlEvent::Disconnected => break,
                    ControlEvent::None => {}
                }
                if let Some(d) = s.claim(0).unwrap() {
                    assert_eq!(d.tag_or_imm, 42);
                    let mut data = [0; 4];
                    s.read_payload(0, &mut data).unwrap();
                    assert_eq!(&data, b"test");
                    allow_complete.recv_timeout(Duration::from_secs(2)).unwrap();
                    s.publish(0, d, &[], COMPLETE).unwrap();
                }
                std::thread::yield_now();
            }
            assert!(mapped_mr.is_none());
        });

        let mut c = Client::connect(&path).unwrap();
        assert_eq!(c.welcome.node, 7);

        let mr = SharedRegion::allocate(4096).unwrap();
        let (mr_id, rkey) = c
            .register_mr(
                mr.raw_fd(),
                mr.len(),
                AccessFlags::LOCAL_WRITE | AccessFlags::REMOTE_WRITE,
            )
            .unwrap();
        assert_eq!((mr_id, rkey), (1, 0xABCD_1234));
        let mut seen = [0u8; 12];
        mr.read_range(0, &mut seen).unwrap();
        assert_eq!(&seen, b"daemon-wrote");

        let i = c
            .post(
                Descriptor {
                    op: OP_SEND,
                    total: 4,
                    length: 4,
                    tag_or_imm: 42,
                    ..Default::default()
                },
                b"test",
            )
            .unwrap()
            .unwrap();
        assert!(c.finish(i).is_err());
        complete.send(()).unwrap();
        while c.state(i).unwrap() != COMPLETE {
            std::thread::yield_now();
        }
        c.finish(i).unwrap();
        c.deregister_mr(mr_id).unwrap();
        drop(c);
        worker.join().unwrap();
        assert!(!path.exists());
        std::fs::remove_file(format!("{}.lock", path.display())).unwrap();
    }

    #[test]
    fn socket_ownership_stale_recovery_and_foreign_path() {
        let path = std::env::temp_dir().join(format!("u4rd-ownership-{}.sock", std::process::id()));
        let welcome = Welcome {
            node: 0,
            epoch: 1,
            digest: [0; 32],
            client: 0,
        };
        let first = Server::bind(&path, welcome).unwrap();
        assert!(Server::bind(&path, welcome).is_err());
        assert!(path.exists());
        drop(first);
        assert!(!path.exists());
        assert!(Server::bind(&path, welcome).is_err());
        let stale = UnixListener::bind(&path).unwrap();
        drop(stale);
        let recovered = Server::bind(
            &path,
            Welcome {
                epoch: 2,
                ..welcome
            },
        )
        .unwrap();
        drop(recovered);
        std::fs::write(&path, b"preserve").unwrap();
        assert!(Server::bind(&path, welcome).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), b"preserve");
        std::fs::remove_file(&path).unwrap();
        std::fs::remove_file(format!("{}.lock", path.display())).unwrap();
    }
}
