//! Context, ProtectionDomain, CompletionQueue, and multi-window RDMA progress engine.

use crate::fast_hash::FastMap;
use crate::{
    ChecksumMode, Error, Result,
    protocol::{CHUNK, EAGER_INLINE_MAX},
    rdma::{AccessFlags, DeviceAttr, EndpointHandle, WcOpcode, WcStatus, WorkCompletion},
};
use crate::{
    mr::{BorrowedMr, OwnedMr},
    qp::{ConnectionRequest, Listener, QueuePair},
};
use std::{
    collections::VecDeque,
    ffi::OsString,
    os::fd::OwnedFd,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use super::inner::*;
use super::*;

/// Connection to a local `usb4-rdmad` daemon.
#[derive(Clone)]
pub struct Context {
    pub(crate) inner: Arc<Mutex<ContextInner>>,
}

impl Context {
    /// Connect to a daemon at the given Unix socket path.
    ///
    /// # Errors
    /// Returns an error if the socket cannot be opened or the daemon rejects
    /// the IPC handshake.
    pub fn open(socket: impl AsRef<Path>) -> Result<Self> {
        let client = Client::connect(socket.as_ref())?;
        let now = Instant::now();
        Ok(Self {
            inner: Arc::new(Mutex::new(ContextInner {
                client,
                last_alive: now,
                last_now: now,
                poll_count: 0,
                failed: false,
                next_cq_id: 1,
                next_listener_low: 1,
                next_local_mr_key: 1u64 << 63,
                next_wire_request: 1,
                next_op_id: 1,
                cqs: FastMap::with_capacity_and_hasher(8, Default::default()),
                qp_send_seq: FastMap::with_capacity_and_hasher(8, Default::default()),
                qp_ordered_ops: FastMap::with_capacity_and_hasher(8, Default::default()),
                held_send_wcs: FastMap::default(),
                recv_ordered_ops: FastMap::default(),
                held_recv_wcs: FastMap::default(),
                ops: Vec::with_capacity(MAX_PENDING_OPS),
                reap_slots: Vec::new(),
                finished_ops: Vec::with_capacity(MAX_PENDING_OPS),
                op_timeout: DEFAULT_OP_TIMEOUT,
            })),
        })
    }

    /// Connect to the daemon at [`default_socket_path`].
    ///
    /// Uses `USB4_RDMA_SOCKET` when set and non-empty, otherwise
    /// `$XDG_RUNTIME_DIR/usb4-rdma/node.sock`, or `/tmp/usb4-rdma-<uid>/node.sock`.
    ///
    /// # Errors
    /// Propagates any error from [`Self::open`].
    pub fn open_default() -> Result<Self> {
        Self::open(default_socket_path())
    }

    pub fn query_device(&self) -> Result<DeviceAttr> {
        let inner = self.inner.lock().map_err(|_| Error::Disconnected)?;
        let w = inner.client.welcome;
        Ok(DeviceAttr {
            node_id: w.node,
            epoch: w.epoch,
            topology_digest: w.digest,
            max_window_bytes: WINDOW as u32,
            max_chunk_bytes: CHUNK as u32,
            max_eager_bytes: EAGER_INLINE_MAX as u32,
            max_mr_count: MAX_CLIENT_MRS as u32,
            supports_one_sided_rdma: true,
            supports_dmabuf: true,
            zero_copy_dma: false,
        })
    }

    pub fn stats(&self) -> Result<FabricStats> {
        let mut inner = self.inner.lock().map_err(|_| Error::Disconnected)?;
        let slot = inner
            .client
            .post(
                Descriptor {
                    op: OP_STATS,
                    ..Default::default()
                },
                &[],
            )?
            .ok_or(Error::Exhausted)?;
        let start = Instant::now();
        let mut last_alive = start;
        while !matches!(inner.client.state(slot)?, COMPLETE | FAILED) {
            let now = Instant::now();
            if now.saturating_duration_since(start) > Duration::from_secs(5) {
                inner.reap_slots.push(slot);
                return Err(Error::Timeout);
            }
            if now.saturating_duration_since(last_alive) >= Duration::from_millis(10) {
                inner.client.alive()?;
                last_alive = now;
            }
            std::thread::yield_now();
        }
        let d = inner.client.finish(slot)?;
        if d.status != STATUS_OK {
            return Err(Error::RemoteError(d.status));
        }
        let meta = unpack_stats_meta(d.rkey);
        Ok(FabricStats {
            node: inner.client.welcome.node,
            epoch: inner.client.welcome.epoch,
            ready: d.flags == 1,
            tx_frames: d.connection,
            rx_frames: d.request,
            forwarded_frames: d.listener,
            tx_payload_bytes: d.total,
            rx_payload_bytes: d.offset,
            checksum_mode: if meta.checksum_full {
                ChecksumMode::FullPayload
            } else {
                ChecksumMode::HeaderOnly
            },
            oob_enabled: meta.oob_enabled,
            oob_tx_packets: d.remote_offset,
            oob_rx_packets: d.tag_or_imm,
            max_hops: u32::from(meta.max_hops),
            transit_vcs: u32::from(meta.transit_vcs),
            link_count: u32::from(meta.link_count),
        })
    }

    pub fn link_stats(&self) -> Result<Vec<LinkStats>> {
        let mut inner = self.inner.lock().map_err(|_| Error::Disconnected)?;
        let slot = inner
            .client
            .post(
                Descriptor {
                    op: OP_STATS,
                    flags: STATS_LINKS_V2,
                    ..Default::default()
                },
                &[],
            )?
            .ok_or(Error::Exhausted)?;
        let start = Instant::now();
        let mut last_alive = start;
        while !matches!(inner.client.state(slot)?, COMPLETE | FAILED) {
            let now = Instant::now();
            if now.saturating_duration_since(start) > Duration::from_secs(5) {
                inner.reap_slots.push(slot);
                return Err(Error::Timeout);
            }
            if now.saturating_duration_since(last_alive) >= Duration::from_millis(10) {
                inner.client.alive()?;
                last_alive = now;
            }
            std::thread::yield_now();
        }
        let d = inner.client.response(slot)?;
        if d.status != STATUS_OK {
            let _ = inner.client.finish(slot);
            return Err(Error::RemoteError(d.status));
        }
        let len = d.length as usize;
        if len > WINDOW || !len.is_multiple_of(LINK_STATS_V2_BYTES) {
            let _ = inner.client.finish(slot);
            return Err(Error::Protocol("invalid v2 link stats payload"));
        }
        let mut raw = vec![0u8; len];
        if len > 0 {
            inner.client.read_completed_stats(slot, &mut raw)?;
        }
        let _ = inner.client.finish(slot)?;
        let mut out = Vec::with_capacity(len / LINK_STATS_V2_BYTES);
        for chunk in raw.as_chunks::<LINK_STATS_V2_BYTES>().0 {
            out.push(decode_link_stats_v2(chunk));
        }
        Ok(out)
    }

    /// Override the per-operation timeout on this context (clamped to >= 100 ms).
    pub fn set_op_timeout(&self, timeout: Duration) -> Result<()> {
        let mut inner = self.inner.lock().map_err(|_| Error::Disconnected)?;
        inner.op_timeout = timeout.max(Duration::from_millis(100));
        Ok(())
    }

    pub fn alloc_pd(&self) -> ProtectionDomain {
        ProtectionDomain {
            inner: self.inner.clone(),
        }
    }

    pub fn create_cq(&self) -> Result<CompletionQueue> {
        let mut inner = self.inner.lock().map_err(|_| Error::Disconnected)?;
        let id = inner.next_cq_id;
        inner.next_cq_id = id.checked_add(1).ok_or(Error::Exhausted)?;
        inner.cqs.insert(id, VecDeque::new());
        Ok(CompletionQueue {
            inner: self.inner.clone(),
            id,
        })
    }
}

/// Protection domain owning memory registrations, listeners, and queue pairs.
#[derive(Clone)]
pub struct ProtectionDomain {
    pub(crate) inner: Arc<Mutex<ContextInner>>,
}

impl ProtectionDomain {
    /// Allocate a shared-memory region mapped into both the caller and the daemon.
    /// Supports `LOCAL_READ`, `LOCAL_WRITE`, `REMOTE_READ`, and `REMOTE_WRITE`.
    pub fn alloc_mr(&self, len: usize, access: AccessFlags) -> Result<OwnedMr> {
        OwnedMr::allocate(self.inner.clone(), len, access)
    }

    /// Register an existing caller-owned `memfd`/shared-memory FD with the daemon.
    pub fn reg_mr_fd(&self, fd: OwnedFd, len: usize, access: AccessFlags) -> Result<OwnedMr> {
        OwnedMr::from_fd(self.inner.clone(), fd, len, access)
    }

    /// Register a Linux `dma-buf` FD (e.g. GPU/UMA export) with `DMA_BUF_IOCTL_SYNC` coherency.
    pub fn reg_mr_dmabuf(&self, fd: OwnedFd, len: usize, access: AccessFlags) -> Result<OwnedMr> {
        OwnedMr::from_dmabuf_fd(self.inner.clone(), fd, len, access)
    }

    /// Borrow an arbitrary host buffer for local operations (`LOCAL_READ | LOCAL_WRITE` only).
    ///
    /// # Safety
    /// `ptr..ptr+len` must remain valid and live until the returned `BorrowedMr` and all
    /// operations using it have completed.
    pub unsafe fn reg_mr_local(
        &self,
        ptr: *mut u8,
        len: usize,
        access: AccessFlags,
    ) -> Result<BorrowedMr> {
        let lkey = {
            let mut inner = self.inner.lock().map_err(|_| Error::Disconnected)?;
            let k = inner.next_local_mr_key;
            inner.next_local_mr_key = k.checked_add(1).ok_or(Error::Exhausted)?;
            k
        };
        // SAFETY: caller upholds buffer lifetime and access contract.
        unsafe { BorrowedMr::new(ptr, len, access, lkey) }
    }

    pub fn listen(&self) -> Result<Listener> {
        Listener::new(self.inner.clone())
    }

    pub fn connect(
        &self,
        remote: &EndpointHandle,
        send_cq: &CompletionQueue,
        recv_cq: &CompletionQueue,
    ) -> Result<QueuePair> {
        self.begin_connect(remote, send_cq, recv_cq)?
            .wait(Duration::from_secs(15))
    }

    /// Post a connection request without waiting for the remote accept.
    pub fn begin_connect(
        &self,
        remote: &EndpointHandle,
        send_cq: &CompletionQueue,
        recv_cq: &CompletionQueue,
    ) -> Result<ConnectionRequest> {
        {
            let state = self.inner.lock().map_err(|_| Error::Disconnected)?;
            if remote.epoch != state.client.welcome.epoch {
                return Err(Error::Protocol("remote handle epoch mismatch"));
            }
        }
        ConnectionRequest::post(
            self.inner.clone(),
            Descriptor {
                op: OP_CONNECT,
                peer: remote.node_id,
                total: remote.listener_id,
                ..Default::default()
            },
            send_cq,
            recv_cq,
        )
    }
}

/// Queue receiving completed work requests (`WorkCompletion`).
pub struct CompletionQueue {
    pub(crate) inner: Arc<Mutex<ContextInner>>,
    pub(crate) id: u64,
}

impl CompletionQueue {
    pub fn poll(&self, out: &mut [WorkCompletion]) -> Result<usize> {
        let mut inner = self.inner.lock().map_err(|_| Error::Disconnected)?;
        inner.drive_all()?;
        let Some(q) = inner.cqs.get_mut(&self.id) else {
            return Err(Error::Stale);
        };
        let mut n = 0;
        while n < out.len() {
            let Some(wc) = q.pop_front() else {
                break;
            };
            out[n] = wc;
            n += 1;
        }
        Ok(n)
    }

    pub fn poll_one(&self) -> Result<Option<WorkCompletion>> {
        let mut buf = [WorkCompletion {
            wr_id: 0,
            status: WcStatus::Success,
            opcode: WcOpcode::Send,
            byte_len: 0,
            tag_or_imm: 0,
            has_imm: false,
            qp_id: 0,
        }; 1];
        let n = self.poll(&mut buf)?;
        Ok((n == 1).then_some(buf[0]))
    }

    /// Pop one completion without re-driving the progress engine.
    pub(crate) fn poll_cached_one(&self) -> Result<Option<WorkCompletion>> {
        let mut inner = self.inner.lock().map_err(|_| Error::Disconnected)?;
        let Some(q) = inner.cqs.get_mut(&self.id) else {
            return Err(Error::Stale);
        };
        Ok(q.pop_front())
    }

    /// Drive progress once and pop up to one completion from each queue under a single lock.
    pub(crate) fn poll_pair(
        &self,
        other: &CompletionQueue,
    ) -> Result<(Option<WorkCompletion>, Option<WorkCompletion>)> {
        if !Arc::ptr_eq(&self.inner, &other.inner) {
            return Err(Error::InvalidArg(
                "completion queues belong to different contexts",
            ));
        }
        let mut inner = self.inner.lock().map_err(|_| Error::Disconnected)?;
        inner.drive_all()?;
        let first = inner.cqs.get_mut(&self.id).ok_or(Error::Stale)?.pop_front();
        let second = inner
            .cqs
            .get_mut(&other.id)
            .ok_or(Error::Stale)?
            .pop_front();
        Ok((first, second))
    }

    pub fn poll_blocking(&self, timeout: Duration) -> Result<WorkCompletion> {
        self.poll_blocking_idle(Duration::from_micros(500), Some(timeout))
    }

    pub fn poll_blocking_idle(
        &self,
        spin_budget: Duration,
        timeout: Option<Duration>,
    ) -> Result<WorkCompletion> {
        if let Some(wc) = self.poll_one()? {
            return Ok(wc);
        }
        let start = Instant::now();
        let spin_limit = timeout.map_or(spin_budget, |t| spin_budget.min(t));
        let mut spins: u32 = 0;
        if spin_limit > Duration::ZERO {
            loop {
                if let Some(wc) = self.poll_one()? {
                    return Ok(wc);
                }
                spins = spins.wrapping_add(1);
                if (spins & 31) == 0 && start.elapsed() >= spin_limit {
                    break;
                }
                std::hint::spin_loop();
            }
        }
        loop {
            if let Some(t) = timeout
                && start.elapsed() >= t
            {
                return Err(Error::Timeout);
            }
            let wake_fd = {
                let mut inner = self.inner.lock().map_err(|_| Error::Disconnected)?;
                inner.last_now = Instant::now();
                inner.client.enter_client_wait();
                let res = (|| {
                    inner.drive_all()?;
                    let q = inner.cqs.get_mut(&self.id).ok_or(Error::Stale)?;
                    let wc = q.pop_front();
                    if wc.is_none() && inner.failed {
                        return Err(Error::Disconnected);
                    }
                    Ok(wc)
                })();
                match res {
                    Ok(Some(wc)) => {
                        inner.client.leave_client_wait();
                        return Ok(wc);
                    }
                    Ok(None) => inner.client.client_wake_fd(),
                    Err(e) => {
                        inner.client.leave_client_wait();
                        return Err(e);
                    }
                }
            };
            let wait_dur = match timeout {
                Some(t) => t
                    .saturating_sub(start.elapsed())
                    .min(Duration::from_millis(10)),
                None => Duration::from_millis(10),
            };
            let poll_res = wait_fd_poll(wake_fd, wait_dur);
            if let Ok(mut inner) = self.inner.lock() {
                inner.client.leave_client_wait();
                inner.last_now = Instant::now();
            }
            poll_res?;
            if let Some(wc) = self.poll_one()? {
                return Ok(wc);
            }
        }
    }
}

impl Drop for CompletionQueue {
    fn drop(&mut self) {
        if let Ok(mut inner) = self.inner.lock() {
            inner.cqs.remove(&self.id);
        }
    }
}

pub(super) fn resolve_default_socket(
    env_socket: Option<OsString>,
    xdg_runtime_dir: Option<OsString>,
    uid: u32,
) -> PathBuf {
    if let Some(socket) = env_socket.filter(|v| !v.is_empty()) {
        return PathBuf::from(socket);
    }
    if let Some(runtime_dir) = xdg_runtime_dir.filter(|v| !v.is_empty()) {
        return PathBuf::from(runtime_dir).join("usb4-rdma/node.sock");
    }
    PathBuf::from(format!("/tmp/usb4-rdma-{uid}/node.sock"))
}

/// Resolve the default daemon Unix socket path.
///
/// Checks `USB4_RDMA_SOCKET`, then `$XDG_RUNTIME_DIR/usb4-rdma/node.sock`,
/// and finally `/tmp/usb4-rdma-<uid>/node.sock`.
pub fn default_socket_path() -> PathBuf {
    // SAFETY: `geteuid` takes no pointers and always succeeds returning the caller's EUID.
    let uid = unsafe { libc::geteuid() };
    resolve_default_socket(
        std::env::var_os("USB4_RDMA_SOCKET"),
        std::env::var_os("XDG_RUNTIME_DIR"),
        uid,
    )
}
