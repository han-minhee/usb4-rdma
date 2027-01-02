//! Two-sided `Send`/`Receive` NDv2 transport over `windows-usb4-rdma` (`ndprov.dll`).
//!
//! Uses page-aligned (4 KiB) registered `IND2MemoryRegion` send/receive rings and lock-free
//! `IND2CompletionQueue::GetResults` polling. On non-Windows hosts, constructors gracefully
//! return `Error::Io(Unsupported)` while keeping framing/ring layout types testable.

use super::ffi::{NDPROV_MAX_QUEUE_DEPTH, RDMA_PAGE_SIZE};
use crate::{
    Event, LinkCapabilities, StreamTransport, TransportKind,
    transport::{RdmaTransport, RdmaTransportDescriptor},
};
use usb4_proto::{Error, NodeId, Result, protocol::Packet};

/// Wire header prefixed to every two-sided NDv2 `Send`/`Receive` slot.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Nd2FrameHeader {
    pub magic: u32,
    pub payload_len: u32,
}

impl Nd2FrameHeader {
    pub const MAGIC: u32 = 0x3244_4E55; // "UND2" LE
    pub const SIZE: usize = std::mem::size_of::<Self>();

    pub fn encode(self) -> [u8; Self::SIZE] {
        let mut b = [0u8; Self::SIZE];
        b[0..4].copy_from_slice(&self.magic.to_le_bytes());
        b[4..8].copy_from_slice(&self.payload_len.to_le_bytes());
        b
    }

    pub fn decode(b: &[u8]) -> Result<Self> {
        if b.len() < Self::SIZE {
            return Err(Error::Protocol("short ND2 frame header"));
        }
        let magic = u32::from_le_bytes([b[0], b[1], b[2], b[3]]);
        if magic != Self::MAGIC {
            return Err(Error::Protocol("invalid ND2 frame header magic"));
        }
        let payload_len = u32::from_le_bytes([b[4], b[5], b[6], b[7]]);
        Ok(Self { magic, payload_len })
    }
}

/// Configuration for a page-aligned NDv2 two-sided `Send`/`Receive` ring.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Nd2Config {
    pub slot_bytes: usize,
    pub send_depth: usize,
    pub recv_depth: usize,
    pub poll_spin_iters: u32,
}

impl Default for Nd2Config {
    fn default() -> Self {
        Self {
            slot_bytes: 64 * 1024,
            send_depth: 64,
            recv_depth: 64,
            poll_spin_iters: 1024,
        }
    }
}

/// Pure-Rust calculation of page-aligned MR layout satisfying `windows-usb4-rdma` constraints.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Nd2RingLayout {
    pub slot_bytes: usize,
    pub send_depth: usize,
    pub recv_depth: usize,
    pub send_region_bytes: usize,
    pub recv_region_bytes: usize,
    pub total_bytes: usize,
}

impl Nd2RingLayout {
    pub fn from_config(cfg: Nd2Config) -> Result<Self> {
        let max_depth = NDPROV_MAX_QUEUE_DEPTH as usize;
        if cfg.send_depth == 0 || cfg.send_depth > max_depth {
            return Err(Error::Config(format!(
                "ND2 send_depth {} out of range 1..={max_depth}",
                cfg.send_depth
            )));
        }
        if cfg.recv_depth == 0 || cfg.recv_depth > max_depth {
            return Err(Error::Config(format!(
                "ND2 recv_depth {} out of range 1..={max_depth}",
                cfg.recv_depth
            )));
        }
        if cfg.slot_bytes < RDMA_PAGE_SIZE {
            return Err(Error::Config(format!(
                "ND2 slot_bytes {} must be >= {RDMA_PAGE_SIZE}",
                cfg.slot_bytes
            )));
        }
        let slot_bytes = cfg
            .slot_bytes
            .checked_add(RDMA_PAGE_SIZE - 1)
            .ok_or_else(|| Error::Config("ND2 slot_bytes overflow".into()))?
            & !(RDMA_PAGE_SIZE - 1);
        let send_region_bytes = slot_bytes
            .checked_mul(cfg.send_depth)
            .ok_or_else(|| Error::Config("ND2 send region overflow".into()))?;
        let recv_region_bytes = slot_bytes
            .checked_mul(cfg.recv_depth)
            .ok_or_else(|| Error::Config("ND2 recv region overflow".into()))?;
        let total_bytes = send_region_bytes
            .checked_add(recv_region_bytes)
            .ok_or_else(|| Error::Config("ND2 total region overflow".into()))?;
        Ok(Self {
            slot_bytes,
            send_depth: cfg.send_depth,
            recv_depth: cfg.recv_depth,
            send_region_bytes,
            recv_region_bytes,
            total_bytes,
        })
    }

    #[inline]
    pub const fn send_offset(&self, slot: usize) -> usize {
        (slot % self.send_depth) * self.slot_bytes
    }

    #[inline]
    pub const fn recv_offset(&self, slot: usize) -> usize {
        self.send_region_bytes + (slot % self.recv_depth) * self.slot_bytes
    }

    #[inline]
    pub const fn max_payload_bytes(&self) -> usize {
        self.slot_bytes - Nd2FrameHeader::SIZE
    }
}

/// Build default [`LinkCapabilities`] for a Windows NDv2 USB4 RDMA link.
pub fn default_nd2_capabilities(peer: NodeId, controller_group: u64) -> LinkCapabilities {
    LinkCapabilities {
        peer,
        speed_mbps: 40_000,
        rx_speed_mbps: 40_000,
        controller_group,
        transport_kind: TransportKind::WindowsNd2,
        kernel_copies: false,
        fixed_buffers: true,
        sqpoll: false,
        zero_copy_dma: false,
    }
}

/// `windows-usb4-rdma` NDv2 link implementing [`StreamTransport`] and [`RdmaTransport`].
pub struct Nd2Link {
    caps: LinkCapabilities,
    layout: Nd2RingLayout,
    #[cfg(target_os = "windows")]
    inner: win::WinNd2Inner,
    #[cfg(not(target_os = "windows"))]
    _closed: bool,
}

impl Nd2Link {
    /// Connect to a peer NDv2 listener at `remote` bound on `local_ip`.
    #[cfg(target_os = "windows")]
    pub fn connect(
        local_ip: std::net::Ipv4Addr,
        remote: std::net::SocketAddrV4,
        caps: LinkCapabilities,
        cfg: Nd2Config,
    ) -> Result<Self> {
        let layout = Nd2RingLayout::from_config(cfg)?;
        let inner = win::WinNd2Inner::connect(local_ip, remote, layout)?;
        Ok(Self {
            caps,
            layout,
            inner,
        })
    }

    /// Accept an incoming peer NDv2 connection on `local`.
    #[cfg(target_os = "windows")]
    pub fn accept(
        local: std::net::SocketAddrV4,
        caps: LinkCapabilities,
        cfg: Nd2Config,
    ) -> Result<Self> {
        let layout = Nd2RingLayout::from_config(cfg)?;
        let inner = win::WinNd2Inner::accept(local, layout)?;
        Ok(Self {
            caps,
            layout,
            inner,
        })
    }

    #[cfg(not(target_os = "windows"))]
    pub fn connect(
        _local_ip: std::net::Ipv4Addr,
        _remote: std::net::SocketAddrV4,
        _caps: LinkCapabilities,
        cfg: Nd2Config,
    ) -> Result<Self> {
        let _ = Nd2RingLayout::from_config(cfg)?;
        Err(Error::Io(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "windows-usb4-nd2 transport requires Windows 11 with ndprov.dll",
        )))
    }

    #[cfg(not(target_os = "windows"))]
    pub fn accept(
        _local: std::net::SocketAddrV4,
        _caps: LinkCapabilities,
        cfg: Nd2Config,
    ) -> Result<Self> {
        let _ = Nd2RingLayout::from_config(cfg)?;
        Err(Error::Io(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "windows-usb4-nd2 transport requires Windows 11 with ndprov.dll",
        )))
    }

    pub fn layout(&self) -> Nd2RingLayout {
        self.layout
    }
}

impl StreamTransport for Nd2Link {
    fn capabilities(&self) -> LinkCapabilities {
        self.caps
    }

    fn try_submit(&mut self, packet: &Packet) -> Result<Option<u64>> {
        let mut frame = vec![0u8; self.layout.max_payload_bytes()];
        let n = packet.encode(&mut frame)?;
        #[cfg(target_os = "windows")]
        {
            self.inner.try_submit_bytes(&frame[..n])
        }
        #[cfg(not(target_os = "windows"))]
        {
            let _ = n;
            Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "windows-usb4-nd2 is only available on Windows",
            )))
        }
    }

    fn poll(&mut self) -> Result<Option<Event>> {
        #[cfg(target_os = "windows")]
        {
            self.inner.poll_event()
        }
        #[cfg(not(target_os = "windows"))]
        {
            Ok(Some(Event::Closed))
        }
    }

    fn shutdown(&mut self) -> Result<()> {
        #[cfg(target_os = "windows")]
        {
            self.inner.shutdown()
        }
        #[cfg(not(target_os = "windows"))]
        {
            self._closed = true;
            Ok(())
        }
    }

    fn spins_in_userspace(&self) -> bool {
        true
    }
}

impl RdmaTransport for Nd2Link {
    fn descriptor(&self) -> RdmaTransportDescriptor {
        RdmaTransportDescriptor::from_link_capabilities(&self.caps, false, true, 1)
    }

    fn transport_label(&self) -> &'static str {
        TransportKind::WindowsNd2.label()
    }

    fn progress(&mut self) -> Result<usize> {
        let mut completed = 0usize;
        while let Some(ev) = self.poll()? {
            completed += 1;
            if matches!(ev, Event::Closed) {
                break;
            }
        }
        Ok(completed)
    }
}

#[cfg(target_os = "windows")]
mod win {
    use super::super::ffi::*;
    use super::{Nd2FrameHeader, Nd2RingLayout};
    use crate::Event;
    use std::alloc::{Layout, alloc_zeroed, dealloc};
    use std::collections::VecDeque;
    use std::ffi::c_void;
    use std::net::{Ipv4Addr, SocketAddrV4};
    use usb4_proto::{Error, Result, protocol::Packet};

    const REQ_RECV_TAG: usize = 1usize << 63;

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn CloseHandle(h_object: *mut c_void) -> i32;
    }

    struct OwnedHandle(*mut c_void);

    // SAFETY: Win32 kernel handle with exclusive ownership.
    unsafe impl Send for OwnedHandle {}

    impl Drop for OwnedHandle {
        fn drop(&mut self) {
            if !self.0.is_null() {
                // SAFETY: Handle was returned by `CreateOverlappedFile` and is owned exclusively.
                unsafe {
                    let _ = CloseHandle(self.0);
                }
                self.0 = std::ptr::null_mut();
            }
        }
    }

    unsafe fn deregister_wait(mr: *mut IND2MemoryRegion) {
        if !mr.is_null() {
            let mut ov = Overlapped::default();
            // SAFETY: Caller ensures `mr` is live; `wait_overlapped` keeps `ov` valid until completion.
            let hr = unsafe { ((*(*mr).vtbl).deregister)(mr, &mut ov) };
            let _ = unsafe { wait_overlapped(mr.cast::<c_void>(), &mut ov, hr) };
        }
    }

    struct PageAlignedBuf {
        ptr: *mut u8,
        layout: Layout,
    }

    // SAFETY: Exclusively owned heap allocation with no thread affinity.
    unsafe impl Send for PageAlignedBuf {}

    impl PageAlignedBuf {
        fn new(bytes: usize) -> Result<Self> {
            let layout = Layout::from_size_align(bytes, RDMA_PAGE_SIZE)
                .map_err(|e| Error::Config(format!("invalid MR layout: {e}")))?;
            // SAFETY: `bytes >= RDMA_PAGE_SIZE` is guaranteed by `Nd2RingLayout`.
            let ptr = unsafe { alloc_zeroed(layout) };
            if ptr.is_null() {
                return Err(Error::Io(std::io::Error::new(
                    std::io::ErrorKind::OutOfMemory,
                    "failed to allocate page-aligned ND2 ring buffer",
                )));
            }
            Ok(Self { ptr, layout })
        }
    }

    impl Drop for PageAlignedBuf {
        fn drop(&mut self) {
            // SAFETY: Only called after `IND2MemoryRegion::Deregister` and `Release`.
            unsafe {
                dealloc(self.ptr, self.layout);
            }
        }
    }

    unsafe fn com_release(ptr: *mut c_void) {
        if !ptr.is_null() {
            let unk = ptr.cast::<*const IUnknownVtbl>();
            // SAFETY: Caller guarantees `ptr` is a live COM interface pointer.
            unsafe {
                ((**unk).release)(ptr);
            }
        }
    }

    unsafe fn wait_overlapped(obj: *mut c_void, ov: &mut Overlapped, hr: i32) -> Result<()> {
        if hr == ND_PENDING {
            let vtbl = obj.cast::<*const IND2OverlappedVtbl>();
            // SAFETY: `obj` implements `IND2Overlapped` and `ov` remains valid until completion.
            let res = unsafe { ((**vtbl).get_overlapped_result)(obj, ov, 1) };
            if !hr_is_ok(res) {
                return Err(Error::Io(std::io::Error::other(format!(
                    "ND2 overlapped completion failed: {} (0x{:08X})",
                    hr_name(res),
                    res as u32
                ))));
            }
            return Ok(());
        }
        if !hr_is_ok(hr) {
            return Err(Error::Io(std::io::Error::other(format!(
                "ND2 operation failed: {} (0x{:08X})",
                hr_name(hr),
                hr as u32
            ))));
        }
        Ok(())
    }

    /// Live Windows NDv2 resources.
    ///
    /// Field drop order is critical: `qp -> mr -> cq -> connector -> adapter -> provider`.
    pub(super) struct WinNd2Inner {
        provider: LoadedNd2Provider,
        adapter: *mut IND2Adapter,
        connector: *mut IND2Connector,
        cq: *mut IND2CompletionQueue,
        mr: *mut IND2MemoryRegion,
        qp: *mut IND2QueuePair,
        _ov_file: OwnedHandle,
        mr_token: u32,
        ring: PageAlignedBuf,
        layout: Nd2RingLayout,
        free_send_slots: VecDeque<usize>,
        next_sub_id: u64,
        inflight_tx: Vec<Option<(u64, usize)>>,
        closed: bool,
    }

    // SAFETY: `Nd2Link` owns all COM objects exclusively and requires `&mut self` for I/O.
    unsafe impl Send for WinNd2Inner {}

    impl WinNd2Inner {
        fn init_common(
            local_ip: Ipv4Addr,
            layout: Nd2RingLayout,
        ) -> Result<(
            LoadedNd2Provider,
            *mut IND2Adapter,
            *mut IND2CompletionQueue,
            *mut IND2MemoryRegion,
            *mut IND2QueuePair,
            *mut IND2Connector,
            OwnedHandle,
            u32,
            PageAlignedBuf,
        )> {
            let provider = LoadedNd2Provider::load()?;
            let adapter_id = provider.resolve_address(local_ip)?;
            let mut adapter_raw: *mut c_void = std::ptr::null_mut();
            // SAFETY: Valid provider pointer and resolved adapter ID.
            let hr = unsafe {
                ((*(*provider.as_ptr()).vtbl).open_adapter)(
                    provider.as_ptr(),
                    &IID_IND2_ADAPTER,
                    adapter_id,
                    &mut adapter_raw,
                )
            };
            if !hr_is_ok(hr) || adapter_raw.is_null() {
                return Err(Error::Config(format!(
                    "IND2Provider::OpenAdapter failed: {} (0x{:08X})",
                    hr_name(hr),
                    hr as u32
                )));
            }
            let adapter = adapter_raw.cast::<IND2Adapter>();

            let mut ov_file: *mut c_void = std::ptr::null_mut();
            // SAFETY: `adapter` is live.
            let hr = unsafe { ((*(*adapter).vtbl).create_overlapped_file)(adapter, &mut ov_file) };
            if !hr_is_ok(hr) || ov_file.is_null() {
                unsafe { com_release(adapter_raw) };
                return Err(Error::Config(format!(
                    "IND2Adapter::CreateOverlappedFile failed: {} (0x{:08X})",
                    hr_name(hr),
                    hr as u32
                )));
            }
            let ov_handle = OwnedHandle(ov_file);

            let cq_depth = (layout.send_depth + layout.recv_depth) as u32;
            let mut cq_raw: *mut c_void = std::ptr::null_mut();
            // SAFETY: `adapter` and `ov_file` are live.
            let hr = unsafe {
                ((*(*adapter).vtbl).create_completion_queue)(
                    adapter,
                    &IID_IND2_COMPLETION_QUEUE,
                    ov_file,
                    cq_depth,
                    0,
                    0,
                    &mut cq_raw,
                )
            };
            if !hr_is_ok(hr) || cq_raw.is_null() {
                unsafe { com_release(adapter_raw) };
                return Err(Error::Config(format!(
                    "IND2Adapter::CreateCompletionQueue failed: {} (0x{:08X})",
                    hr_name(hr),
                    hr as u32
                )));
            }
            let cq = cq_raw.cast::<IND2CompletionQueue>();

            let mut mr_raw: *mut c_void = std::ptr::null_mut();
            // SAFETY: `adapter` and `ov_file` are live.
            let hr = unsafe {
                ((*(*adapter).vtbl).create_memory_region)(
                    adapter,
                    &IID_IND2_MEMORY_REGION,
                    ov_file,
                    &mut mr_raw,
                )
            };
            if !hr_is_ok(hr) || mr_raw.is_null() {
                unsafe {
                    com_release(cq_raw);
                    com_release(adapter_raw);
                }
                return Err(Error::Config(format!(
                    "IND2Adapter::CreateMemoryRegion failed: {} (0x{:08X})",
                    hr_name(hr),
                    hr as u32
                )));
            }
            let mr = mr_raw.cast::<IND2MemoryRegion>();

            let ring = match PageAlignedBuf::new(layout.total_bytes) {
                Ok(b) => b,
                Err(e) => {
                    unsafe {
                        com_release(mr_raw);
                        com_release(cq_raw);
                        com_release(adapter_raw);
                    }
                    return Err(e);
                }
            };

            let mut ov = Overlapped::default();
            // SAFETY: `ring.ptr` is 4 KiB-aligned and `layout.total_bytes` is a multiple of 4 KiB.
            // `windows-usb4-rdma` v0.1.1 accepts only `0` or `ND_MR_FLAG_ALLOW_LOCAL_WRITE`.
            let hr = unsafe {
                ((*(*mr).vtbl).register)(
                    mr,
                    ring.ptr.cast::<c_void>(),
                    layout.total_bytes,
                    ND_MR_FLAG_ALLOW_LOCAL_WRITE,
                    &mut ov,
                )
            };
            if let Err(e) = unsafe { wait_overlapped(mr_raw, &mut ov, hr) } {
                unsafe {
                    com_release(mr_raw);
                    com_release(cq_raw);
                    com_release(adapter_raw);
                }
                return Err(e);
            }
            // SAFETY: MR is registered.
            let mr_token = unsafe { ((*(*mr).vtbl).get_local_token)(mr) };

            let mut qp_raw: *mut c_void = std::ptr::null_mut();
            // SAFETY: `adapter` and `cq` are live; `max_sge=1` per `ndprov.h` limit.
            let hr = unsafe {
                ((*(*adapter).vtbl).create_queue_pair)(
                    adapter,
                    &IID_IND2_QUEUE_PAIR,
                    cq_raw,
                    cq_raw,
                    std::ptr::null_mut(),
                    layout.recv_depth as u32,
                    layout.send_depth as u32,
                    1,
                    1,
                    0,
                    &mut qp_raw,
                )
            };
            if !hr_is_ok(hr) || qp_raw.is_null() {
                unsafe {
                    deregister_wait(mr);
                    com_release(mr_raw);
                    com_release(cq_raw);
                    com_release(adapter_raw);
                }
                return Err(Error::Config(format!(
                    "IND2Adapter::CreateQueuePair failed: {} (0x{:08X})",
                    hr_name(hr),
                    hr as u32
                )));
            }
            let qp = qp_raw.cast::<IND2QueuePair>();

            let mut conn_raw: *mut c_void = std::ptr::null_mut();
            // SAFETY: `adapter` and `ov_file` are live.
            let hr = unsafe {
                ((*(*adapter).vtbl).create_connector)(
                    adapter,
                    &IID_IND2_CONNECTOR,
                    ov_file,
                    &mut conn_raw,
                )
            };
            if !hr_is_ok(hr) || conn_raw.is_null() {
                unsafe {
                    com_release(qp_raw);
                    deregister_wait(mr);
                    com_release(mr_raw);
                    com_release(cq_raw);
                    com_release(adapter_raw);
                }
                return Err(Error::Config(format!(
                    "IND2Adapter::CreateConnector failed: {} (0x{:08X})",
                    hr_name(hr),
                    hr as u32
                )));
            }
            let connector = conn_raw.cast::<IND2Connector>();

            Ok((
                provider, adapter, cq, mr, qp, connector, ov_handle, mr_token, ring,
            ))
        }

        fn post_recv_slot(&mut self, slot: usize) -> Result<()> {
            let offset = self.layout.recv_offset(slot);
            // SAFETY: `offset + slot_bytes <= total_bytes` and `slot_bytes` is 4 KiB-aligned.
            let ptr = unsafe { self.ring.ptr.add(offset) };
            let sge = Nd2Sge {
                buffer: ptr.cast::<c_void>(),
                buffer_length: self.layout.slot_bytes as u32,
                memory_region_token: self.mr_token,
            };
            let ctx = (REQ_RECV_TAG | slot) as *mut c_void;
            // SAFETY: `qp` is live and `sge` buffer lies within the registered page-aligned MR.
            let hr = unsafe { ((*(*self.qp).vtbl).receive)(self.qp, ctx, &sge, 1) };
            if !hr_is_ok(hr) {
                return Err(Error::Io(std::io::Error::other(format!(
                    "IND2QueuePair::Receive failed: {} (0x{:08X})",
                    hr_name(hr),
                    hr as u32
                ))));
            }
            Ok(())
        }

        #[allow(clippy::too_many_arguments)]
        fn finish_init(
            provider: LoadedNd2Provider,
            adapter: *mut IND2Adapter,
            connector: *mut IND2Connector,
            cq: *mut IND2CompletionQueue,
            mr: *mut IND2MemoryRegion,
            qp: *mut IND2QueuePair,
            ov_file: OwnedHandle,
            mr_token: u32,
            ring: PageAlignedBuf,
            layout: Nd2RingLayout,
        ) -> Result<Self> {
            let mut inner = Self {
                provider,
                adapter,
                connector,
                cq,
                mr,
                qp,
                _ov_file: ov_file,
                mr_token,
                ring,
                layout,
                free_send_slots: (0..layout.send_depth).collect(),
                next_sub_id: 1,
                inflight_tx: vec![None; layout.send_depth],
                closed: false,
            };
            for slot in 0..layout.recv_depth {
                inner.post_recv_slot(slot)?;
            }
            Ok(inner)
        }

        pub(super) fn connect(
            local_ip: Ipv4Addr,
            remote: SocketAddrV4,
            layout: Nd2RingLayout,
        ) -> Result<Self> {
            let (provider, adapter, cq, mr, qp, connector, ov_file, mr_token, ring) =
                Self::init_common(local_ip, layout)?;
            let mut inner = Self::finish_init(
                provider, adapter, connector, cq, mr, qp, ov_file, mr_token, ring, layout,
            )?;
            let local_sin = SockAddrIn::new(local_ip, 0);
            // SAFETY: Valid connector and sockaddr.
            let hr = unsafe {
                ((*(*inner.connector).vtbl).bind)(
                    inner.connector,
                    &local_sin,
                    std::mem::size_of::<SockAddrIn>() as u32,
                )
            };
            if !hr_is_ok(hr) {
                return Err(Error::Io(std::io::Error::other(format!(
                    "IND2Connector::Bind failed: {} (0x{:08X})",
                    hr_name(hr),
                    hr as u32
                ))));
            }
            let remote_sin = SockAddrIn::new(*remote.ip(), remote.port());
            let mut ov = Overlapped::default();
            // SAFETY: All COM handles are live; `ov` stays pinned until `wait_overlapped` returns.
            let hr = unsafe {
                ((*(*inner.connector).vtbl).connect)(
                    inner.connector,
                    inner.qp.cast::<c_void>(),
                    &remote_sin,
                    std::mem::size_of::<SockAddrIn>() as u32,
                    0,
                    0,
                    std::ptr::null(),
                    0,
                    &mut ov,
                )
            };
            unsafe { wait_overlapped(inner.connector.cast::<c_void>(), &mut ov, hr)? };
            let mut cov = Overlapped::default();
            // SAFETY: `Connect` succeeded; finalize handshake via `CompleteConnect`.
            let hr =
                unsafe { ((*(*inner.connector).vtbl).complete_connect)(inner.connector, &mut cov) };
            unsafe { wait_overlapped(inner.connector.cast::<c_void>(), &mut cov, hr)? };
            Ok(inner)
        }

        pub(super) fn accept(local: SocketAddrV4, layout: Nd2RingLayout) -> Result<Self> {
            let (provider, adapter, cq, mr, qp, connector, ov_file, mr_token, ring) =
                Self::init_common(*local.ip(), layout)?;
            let mut listener_ov_raw: *mut c_void = std::ptr::null_mut();
            // SAFETY: `adapter` is live.
            let hr = unsafe {
                ((*(*adapter).vtbl).create_overlapped_file)(adapter, &mut listener_ov_raw)
            };
            if !hr_is_ok(hr) || listener_ov_raw.is_null() {
                // Ensure `init_common` resources release cleanly via `WinNd2Inner::drop`.
                let _cleanup = Self {
                    provider,
                    adapter,
                    connector,
                    cq,
                    mr,
                    qp,
                    _ov_file: ov_file,
                    mr_token,
                    ring,
                    layout,
                    free_send_slots: VecDeque::new(),
                    next_sub_id: 1,
                    inflight_tx: Vec::new(),
                    closed: true,
                };
                return Err(Error::Config(format!(
                    "IND2Adapter::CreateOverlappedFile (listener) failed: {} (0x{:08X})",
                    hr_name(hr),
                    hr as u32
                )));
            }
            let _listener_ov = OwnedHandle(listener_ov_raw);
            let mut listener_raw: *mut c_void = std::ptr::null_mut();
            // SAFETY: `adapter` and `listener_ov_raw` are live.
            let hr = unsafe {
                ((*(*adapter).vtbl).create_listener)(
                    adapter,
                    &IID_IND2_LISTENER,
                    listener_ov_raw,
                    &mut listener_raw,
                )
            };
            if !hr_is_ok(hr) || listener_raw.is_null() {
                let _cleanup = Self {
                    provider,
                    adapter,
                    connector,
                    cq,
                    mr,
                    qp,
                    _ov_file: ov_file,
                    mr_token,
                    ring,
                    layout,
                    free_send_slots: VecDeque::new(),
                    next_sub_id: 1,
                    inflight_tx: Vec::new(),
                    closed: true,
                };
                return Err(Error::Config(format!(
                    "IND2Adapter::CreateListener failed: {} (0x{:08X})",
                    hr_name(hr),
                    hr as u32
                )));
            }
            let listener = listener_raw.cast::<IND2Listener>();
            let sin = SockAddrIn::new(*local.ip(), local.port());
            let res = (|| -> Result<Self> {
                let inner = Self::finish_init(
                    provider, adapter, connector, cq, mr, qp, ov_file, mr_token, ring, layout,
                )?;
                // SAFETY: Valid listener and sockaddr.
                let hr = unsafe {
                    ((*(*listener).vtbl).bind)(
                        listener,
                        &sin,
                        std::mem::size_of::<SockAddrIn>() as u32,
                    )
                };
                if !hr_is_ok(hr) {
                    return Err(Error::Io(std::io::Error::other(format!(
                        "IND2Listener::Bind failed: {} (0x{:08X})",
                        hr_name(hr),
                        hr as u32
                    ))));
                }
                // SAFETY: Bound listener.
                let hr = unsafe { ((*(*listener).vtbl).listen)(listener, 4) };
                if !hr_is_ok(hr) {
                    return Err(Error::Io(std::io::Error::other(format!(
                        "IND2Listener::Listen failed: {} (0x{:08X})",
                        hr_name(hr),
                        hr as u32
                    ))));
                }
                let mut lov = Overlapped::default();
                // SAFETY: Live listener and connector.
                let hr = unsafe {
                    ((*(*listener).vtbl).get_connection_request)(
                        listener,
                        inner.connector.cast::<c_void>(),
                        &mut lov,
                    )
                };
                unsafe { wait_overlapped(listener_raw, &mut lov, hr)? };
                let mut aov = Overlapped::default();
                // SAFETY: Pending connection request is queued on `inner.connector`.
                let hr = unsafe {
                    ((*(*inner.connector).vtbl).accept)(
                        inner.connector,
                        inner.qp.cast::<c_void>(),
                        0,
                        0,
                        std::ptr::null(),
                        0,
                        &mut aov,
                    )
                };
                unsafe { wait_overlapped(inner.connector.cast::<c_void>(), &mut aov, hr)? };
                Ok(inner)
            })();
            // SAFETY: Listener is always released before `_listener_ov` drops.
            unsafe { com_release(listener_raw) };
            res
        }

        pub(super) fn try_submit_bytes(&mut self, payload: &[u8]) -> Result<Option<u64>> {
            if self.closed {
                return Err(Error::Io(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "ND2 link closed",
                )));
            }
            let Some(slot) = self.free_send_slots.pop_front() else {
                return Ok(None);
            };
            let hdr = Nd2FrameHeader {
                magic: Nd2FrameHeader::MAGIC,
                payload_len: payload.len() as u32,
            }
            .encode();
            let total_len = Nd2FrameHeader::SIZE + payload.len();
            if total_len > self.layout.slot_bytes {
                self.free_send_slots.push_front(slot);
                return Err(Error::Protocol("ND2 frame exceeds slot size"));
            }
            let offset = self.layout.send_offset(slot);
            // SAFETY: `slot` is exclusively owned while absent from `free_send_slots`.
            let dst =
                unsafe { std::slice::from_raw_parts_mut(self.ring.ptr.add(offset), total_len) };
            dst[..Nd2FrameHeader::SIZE].copy_from_slice(&hdr);
            dst[Nd2FrameHeader::SIZE..].copy_from_slice(payload);

            let sge = Nd2Sge {
                buffer: dst.as_mut_ptr().cast::<c_void>(),
                buffer_length: total_len as u32,
                memory_region_token: self.mr_token,
            };
            let sub_id = self.next_sub_id;
            self.next_sub_id += 1;
            self.inflight_tx[slot] = Some((sub_id, payload.len()));
            // SAFETY: `qp` is live and `sge` buffer is page-aligned inside the registered MR.
            let hr = unsafe { ((*(*self.qp).vtbl).send)(self.qp, slot as *mut c_void, &sge, 1, 0) };
            if !hr_is_ok(hr) {
                self.inflight_tx[slot] = None;
                self.free_send_slots.push_front(slot);
                return Err(Error::Io(std::io::Error::other(format!(
                    "IND2QueuePair::Send failed: {} (0x{:08X})",
                    hr_name(hr),
                    hr as u32
                ))));
            }
            Ok(Some(sub_id))
        }

        pub(super) fn poll_event(&mut self) -> Result<Option<Event>> {
            let mut result = Nd2Result::default();
            // SAFETY: `cq` is live and `result` is writable.
            let count = unsafe { ((*(*self.cq).vtbl).get_results)(self.cq, &mut result, 1) };
            if count == 0 {
                return Ok(None);
            }
            let ctx = result.request_context as usize;
            if !hr_is_ok(result.status) {
                if result.status == ND_CANCELED
                    || result.status == ND_CONNECTION_ABORTED
                    || result.status == ND_DEVICE_REMOVED
                {
                    self.closed = true;
                    return Ok(Some(Event::Closed));
                }
                return Err(Error::Io(std::io::Error::other(format!(
                    "ND2 completion failed: {} (0x{:08X})",
                    hr_name(result.status),
                    result.status as u32
                ))));
            }
            if (ctx & REQ_RECV_TAG) != 0 {
                let slot = ctx & !REQ_RECV_TAG;
                let offset = self.layout.recv_offset(slot);
                let got = result.bytes_transferred as usize;
                if got < Nd2FrameHeader::SIZE || got > self.layout.slot_bytes {
                    return Err(Error::Protocol("invalid ND2 received frame length"));
                }
                // SAFETY: Slot was owned by hardware until CQ completion arrived.
                let slice = unsafe { std::slice::from_raw_parts(self.ring.ptr.add(offset), got) };
                let hdr = Nd2FrameHeader::decode(slice)?;
                let plen = hdr.payload_len as usize;
                if Nd2FrameHeader::SIZE + plen > got {
                    return Err(Error::Protocol("truncated ND2 frame payload"));
                }
                let pkt =
                    Packet::decode(&slice[Nd2FrameHeader::SIZE..Nd2FrameHeader::SIZE + plen])?;
                self.post_recv_slot(slot)?;
                Ok(Some(Event::Received(pkt)))
            } else {
                let slot = ctx;
                let info = self.inflight_tx.get_mut(slot).and_then(Option::take);
                self.free_send_slots.push_back(slot);
                if let Some((sub_id, bytes)) = info {
                    Ok(Some(Event::Sent(sub_id, bytes)))
                } else {
                    Ok(None)
                }
            }
        }

        pub(super) fn shutdown(&mut self) -> Result<()> {
            if self.closed {
                return Ok(());
            }
            self.closed = true;
            let mut ov = Overlapped::default();
            // SAFETY: `connector` is live; `wait_overlapped` keeps `ov` valid until completion.
            let hr = unsafe { ((*(*self.connector).vtbl).disconnect)(self.connector, &mut ov) };
            let _ = unsafe { wait_overlapped(self.connector.cast::<c_void>(), &mut ov, hr) };
            // SAFETY: `qp` is live.
            let _ = unsafe { ((*(*self.qp).vtbl).flush)(self.qp) };
            Ok(())
        }
    }

    impl Drop for WinNd2Inner {
        fn drop(&mut self) {
            let _ = self.shutdown();
            // SAFETY: Strict reverse creation order before `PageAlignedBuf`, `OwnedHandle`,
            // and `LoadedNd2Provider` drop.
            unsafe {
                com_release(self.qp.cast::<c_void>());
                deregister_wait(self.mr);
                com_release(self.mr.cast::<c_void>());
                com_release(self.cq.cast::<c_void>());
                com_release(self.connector.cast::<c_void>());
                com_release(self.adapter.cast::<c_void>());
            }
            let _ = &self.provider;
        }
    }
}
