//! Native RDMA Verbs (`libibverbs` / macOS `/usr/lib/librdma.dylib`) transport.
//!
//! Loads the system RDMA verbs library dynamically at runtime via `libloading`
//! so builds succeed cleanly without C header/linker dependencies on either
//! macOS (Apple Silicon Thunderbolt RDMA, macOS 26.2+) or Linux (`libibverbs.so.1`).
//!
//! Uses a fixed 2-MR ring design (`64` TX slots + `128` RX slots of `65_664` bytes)
//! to guarantee zero per-packet heap allocation while staying well below Apple's
//! early-driver memory-region ceiling.

use crate::{LinkCapabilities, TransportKind, memory::AlignedRegion};
use std::{
    ffi::{CStr, c_int, c_uint},
    os::fd::RawFd,
    sync::Arc,
};
use usb4_proto::{Error, Result, protocol::PacketPool};

use super::transport::*;
use super::*;

/// Wire metadata exchanged over out-of-band TCP bootstrap to connect two RC QPs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RdmaQpMetadata {
    pub qpn: u32,
    pub psn: u32,
    pub lid: u16,
    pub mtu: u8,
    pub gid_index: u8,
    pub gid: [u8; 16],
    pub guid: u64,
    pub is_thunderbolt: bool,
    pub speed_mbps: u32,
}

pub(super) struct VerbsHandles {
    pub(super) api: Arc<VerbsApi>,
    pub(super) ctx: *mut IbvContext,
    pub(super) pd: *mut IbvPd,
    pub(super) channel: *mut IbvCompChannel,
    pub(super) send_cq: *mut IbvCq,
    pub(super) recv_cq: *mut IbvCq,
    pub(super) tx_mr: *mut IbvMr,
    pub(super) rx_mr: *mut IbvMr,
    pub(super) qp: *mut IbvQp,
    pub(super) _tx_region: AlignedRegion,
    pub(super) _rx_region: AlignedRegion,
}

// SAFETY: `VerbsHandles` owns all `ibv_*` handles exclusively and is only moved
// to the single `Service` or `ThreadedLink` thread that polls the link.
unsafe impl Send for VerbsHandles {}

impl Drop for VerbsHandles {
    fn drop(&mut self) {
        // SAFETY: teardown strictly follows reverse creation order: QP -> CQs -> MRs -> channel -> PD -> ctx.
        unsafe {
            if !self.qp.is_null() {
                let _ = (self.api.destroy_qp)(self.qp);
            }
            if !self.send_cq.is_null() {
                let _ = (self.api.destroy_cq)(self.send_cq);
            }
            if !self.recv_cq.is_null() && self.recv_cq != self.send_cq {
                let _ = (self.api.destroy_cq)(self.recv_cq);
            }
            if !self.tx_mr.is_null() {
                let _ = (self.api.dereg_mr)(self.tx_mr);
            }
            if !self.rx_mr.is_null() {
                let _ = (self.api.dereg_mr)(self.rx_mr);
            }
            if !self.channel.is_null()
                && let Some(destroy_ch) = self.api.destroy_comp_channel
            {
                let _ = destroy_ch(self.channel);
            }
            if !self.pd.is_null() {
                let _ = (self.api.dealloc_pd)(self.pd);
            }
            if !self.ctx.is_null() {
                let _ = (self.api.close_device)(self.ctx);
            }
        }
    }
}

/// Prepared local RC Queue Pair ready to exchange metadata and transition to `RTR`/`RTS`.
pub struct RdmaPendingEndpoint {
    pub(super) handles: VerbsHandles,
    pub(super) local: RdmaQpMetadata,
    pub(super) tx_base: u64,
    pub(super) tx_lkey: u32,
    pub(super) rx_base: u64,
    pub(super) rx_lkey: u32,
    pub(super) rx_sges: Box<[IbvSge; RX_SLOTS]>,
    pub(super) rx_wrs: Box<[IbvRecvWr; RX_SLOTS]>,
    pub(super) comp_fd: Option<RawFd>,
    pub(super) max_inline_data: u32,
}

fn local_iface_for_ip(target: std::net::IpAddr) -> Option<String> {
    let mut head: *mut libc::ifaddrs = std::ptr::null_mut();
    // SAFETY: `head` is an out-pointer populated by `getifaddrs` and freed via `freeifaddrs`.
    if unsafe { libc::getifaddrs(&mut head) } != 0 || head.is_null() {
        return None;
    }
    struct Guard(*mut libc::ifaddrs);
    impl Drop for Guard {
        fn drop(&mut self) {
            // SAFETY: `self.0` was returned by a successful `getifaddrs` call.
            unsafe { libc::freeifaddrs(self.0) };
        }
    }
    let _guard = Guard(head);
    let mut cur = head;
    while !cur.is_null() {
        // SAFETY: `cur` points to a valid node in the `ifaddrs` linked list.
        let ifa = unsafe { &*cur };
        if !ifa.ifa_name.is_null() && !ifa.ifa_addr.is_null() {
            // SAFETY: `ifa_addr` points to a valid socket address structure.
            let family = unsafe { (*ifa.ifa_addr).sa_family } as c_int;
            let matched = match (target, family) {
                (std::net::IpAddr::V4(want), libc::AF_INET) => {
                    // SAFETY: `sa_family == AF_INET` guarantees `sockaddr_in` layout.
                    let sin = unsafe { &*(ifa.ifa_addr.cast::<libc::sockaddr_in>()) };
                    std::net::Ipv4Addr::from(u32::from_be(sin.sin_addr.s_addr)) == want
                }
                (std::net::IpAddr::V6(want), libc::AF_INET6) => {
                    // SAFETY: `sa_family == AF_INET6` guarantees `sockaddr_in6` layout.
                    let sin6 = unsafe { &*(ifa.ifa_addr.cast::<libc::sockaddr_in6>()) };
                    std::net::Ipv6Addr::from(sin6.sin6_addr.s6_addr) == want
                }
                _ => false,
            };
            if matched {
                // SAFETY: `ifa_name` is a NUL-terminated C string owned by the `ifaddrs` list.
                return Some(
                    unsafe { CStr::from_ptr(ifa.ifa_name) }
                        .to_string_lossy()
                        .into_owned(),
                );
            }
        }
        cur = ifa.ifa_next;
    }
    None
}

fn rdma_device_matches_iface(dev_name: &str, iface: &str) -> bool {
    #[cfg(target_os = "macos")]
    {
        return dev_name == format!("rdma_{iface}");
    }
    #[cfg(target_os = "linux")]
    {
        let ndevs = std::path::Path::new("/sys/class/infiniband")
            .join(dev_name)
            .join("ports/1/gid_attrs/ndevs");
        if let Ok(entries) = std::fs::read_dir(ndevs) {
            for entry in entries.flatten() {
                if std::fs::read_to_string(entry.path())
                    .ok()
                    .is_some_and(|s| s.trim() == iface)
                {
                    return true;
                }
            }
        }
        false
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        let _ = (dev_name, iface);
        false
    }
}

impl RdmaPendingEndpoint {
    /// Open an active RDMA Verbs device, register the 2 fixed ring MRs, transition QP to `INIT`,
    /// and pre-post all `RX_SLOTS` receive work requests.
    pub fn prepare(device_name: Option<&str>, prefer_thunderbolt: bool) -> Result<Self> {
        Self::prepare_for_local_ip(device_name, None, prefer_thunderbolt)
    }

    /// Like [`Self::prepare`], but when `device_name` is `None` prefers the RDMA device bound
    /// to the local OS interface owning `local_ip` (for multi-port Thunderbolt setups).
    pub fn prepare_for_local_ip(
        device_name: Option<&str>,
        local_ip: Option<std::net::IpAddr>,
        prefer_thunderbolt: bool,
    ) -> Result<Self> {
        let api = VerbsApi::load()?;
        let matched_iface = if device_name.is_none() {
            local_ip.and_then(local_iface_for_ip)
        } else {
            None
        };
        let mut count: c_int = 0;
        // SAFETY: `count` is valid stack storage.
        let list = unsafe { (api.get_device_list)(&mut count) };
        if list.is_null() || count <= 0 {
            if !list.is_null() {
                // SAFETY: `list` was returned by `ibv_get_device_list`.
                unsafe { (api.free_device_list)(list) };
            }
            return Err(Error::Config("no RDMA verbs devices available".into()));
        }
        struct ListGuard(Arc<VerbsApi>, *mut *mut IbvDevice);
        impl Drop for ListGuard {
            fn drop(&mut self) {
                // SAFETY: `self.1` was returned by `ibv_get_device_list`.
                unsafe { (self.0.free_device_list)(self.1) };
            }
        }
        let _guard = ListGuard(Arc::clone(&api), list);

        let mut chosen: Option<(
            *mut IbvDevice,
            *mut IbvContext,
            IbvPortAttr,
            u64,
            bool,
            bool,
        )> = None;
        for i in 0..count as usize {
            // SAFETY: `i < count` within `ibv_get_device_list` array.
            let dev = unsafe { *list.add(i) };
            if dev.is_null() {
                continue;
            }
            // SAFETY: `dev` is valid.
            let name_ptr = unsafe { (api.get_device_name)(dev) };
            let name = if name_ptr.is_null() {
                String::new()
            } else {
                // SAFETY: `get_device_name` returns a NUL-terminated string.
                unsafe { CStr::from_ptr(name_ptr) }
                    .to_string_lossy()
                    .into_owned()
            };
            if let Some(wanted) = device_name
                && name != wanted
            {
                continue;
            }
            // SAFETY: `dev` is valid.
            let ctx = unsafe { (api.open_device)(dev) };
            if ctx.is_null() {
                continue;
            }
            // SAFETY: `ctx` is an opened live `IbvContext`.
            let Ok(port_attr) = (unsafe { api.query_port(ctx, 1) }) else {
                // SAFETY: `ctx` was opened above.
                unsafe {
                    let _ = (api.close_device)(ctx);
                }
                continue;
            };
            if port_attr.state != IBV_PORT_ACTIVE {
                // SAFETY: `ctx` was opened above.
                unsafe {
                    let _ = (api.close_device)(ctx);
                }
                continue;
            }
            // SAFETY: `dev` is valid.
            let transport_type = unsafe { (*dev).transport_type };
            let is_tb = is_thunderbolt_device(&name, transport_type, port_attr.link_layer);
            let iface_match = matched_iface
                .as_deref()
                .is_some_and(|ifname| rdma_device_matches_iface(&name, ifname));
            // SAFETY: `dev` is valid.
            let guid = unsafe { (api.get_device_guid)(dev) };
            let replace = chosen
                .as_ref()
                .is_none_or(|(_, _, _, _, prev_tb, prev_match)| {
                    (iface_match, prefer_thunderbolt && is_tb)
                        > (*prev_match, prefer_thunderbolt && *prev_tb)
                });
            if replace {
                if let Some((_, prev_ctx, _, _, _, _)) = chosen.take() {
                    // SAFETY: closing unselected context.
                    unsafe {
                        let _ = (api.close_device)(prev_ctx);
                    }
                }
                chosen = Some((dev, ctx, port_attr, guid, is_tb, iface_match));
                if device_name.is_some()
                    || iface_match
                    || (matched_iface.is_none() && prefer_thunderbolt && is_tb)
                {
                    break;
                }
            } else {
                // SAFETY: closing unselected context.
                unsafe {
                    let _ = (api.close_device)(ctx);
                }
            }
        }

        let (_dev, ctx, port_attr, guid, is_tb, _iface_match) = chosen.ok_or_else(|| {
            Error::Config(
                "no active RDMA verbs port found (check `rdma_ctl status` / cable)".into(),
            )
        })?;
        let (gid_index, gid) = query_best_gid(&api, ctx, 1, is_tb);

        let mut tx_region = AlignedRegion::new(TX_SLOTS * SLOT_BYTES)?;
        let mut rx_region = AlignedRegion::new(RX_SLOTS * SLOT_BYTES)?;

        // SAFETY: `ctx` is an opened live context.
        let pd = unsafe { (api.alloc_pd)(ctx) };
        if pd.is_null() {
            // SAFETY: `ctx` is live.
            unsafe {
                let _ = (api.close_device)(ctx);
            }
            return Err(Error::Exhausted);
        }

        let channel = api
            .create_comp_channel
            // SAFETY: `ctx` is live.
            .map(|f| unsafe { f(ctx) })
            .unwrap_or(std::ptr::null_mut());
        let comp_fd = if !channel.is_null() {
            // SAFETY: `channel` was returned non-null by `ibv_create_comp_channel`.
            let fd = unsafe { (*channel).fd };
            // SAFETY: setting O_NONBLOCK/FD_CLOEXEC on live comp channel fd.
            let ok = unsafe {
                let flags = libc::fcntl(fd, libc::F_GETFL);
                flags >= 0
                    && libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) == 0
                    && libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) == 0
            };
            ok.then_some(fd)
        } else {
            None
        };

        // SAFETY: `ctx` is live and `CQ_DEPTH` is positive.
        let send_cq = unsafe {
            (api.create_cq)(ctx, CQ_DEPTH, std::ptr::null_mut(), std::ptr::null_mut(), 0)
        };
        // SAFETY: `ctx` is live; `channel` may be null if comp channel is unavailable.
        let recv_cq = unsafe { (api.create_cq)(ctx, CQ_DEPTH, std::ptr::null_mut(), channel, 0) };
        let tx_base_ptr = tx_region.as_mut_slice().as_mut_ptr();
        let rx_base_ptr = rx_region.as_mut_slice().as_mut_ptr();

        let tx_mr = if send_cq.is_null() || recv_cq.is_null() {
            std::ptr::null_mut()
        } else {
            // SAFETY: `pd` and region buffers are valid until `VerbsHandles::drop` deregisters MRs first.
            unsafe {
                (api.reg_mr)(
                    pd,
                    tx_base_ptr.cast(),
                    TX_SLOTS * SLOT_BYTES,
                    IBV_ACCESS_LOCAL_WRITE,
                )
            }
        };
        let rx_mr = if tx_mr.is_null() {
            std::ptr::null_mut()
        } else {
            // SAFETY: `pd` and `rx_region` stay live until after `dereg_mr`.
            unsafe {
                (api.reg_mr)(
                    pd,
                    rx_base_ptr.cast(),
                    RX_SLOTS * SLOT_BYTES,
                    IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE,
                )
            }
        };

        let mut init_attr = IbvQpInitAttr {
            qp_context: std::ptr::null_mut(),
            send_cq,
            recv_cq,
            srq: std::ptr::null_mut(),
            cap: IbvQpCap {
                max_send_wr: TX_SLOTS as u32,
                max_recv_wr: RX_SLOTS as u32,
                max_send_sge: 1,
                max_recv_sge: 1,
                max_inline_data: 256,
            },
            qp_type: IBV_QPT_RC,
            sq_sig_all: 0,
        };
        let qp = if rx_mr.is_null() {
            std::ptr::null_mut()
        } else {
            // Try inline small-message sends first; fall back to 0 if provider rejects it.
            // SAFETY: `pd` and CQs are valid when `rx_mr` is non-null.
            let q = unsafe { (api.create_qp)(pd, &mut init_attr) };
            if !q.is_null() {
                q
            } else {
                init_attr.cap.max_inline_data = 0;
                // SAFETY: retry with zero inline payload for strict providers.
                unsafe { (api.create_qp)(pd, &mut init_attr) }
            }
        };
        let max_inline_data = init_attr.cap.max_inline_data;

        let mut handles = VerbsHandles {
            api,
            ctx,
            pd,
            channel,
            send_cq,
            recv_cq,
            tx_mr,
            rx_mr,
            qp,
            _tx_region: tx_region,
            _rx_region: rx_region,
        };
        if handles.qp.is_null() {
            return Err(Error::Config(
                "failed to allocate RDMA verbs CQ/MR/QP".into(),
            ));
        }

        // Transition RESET -> INIT.
        let mut qp_attr = IbvQpAttr {
            qp_state: IBV_QPS_INIT,
            pkey_index: 0,
            port_num: 1,
            qp_access_flags: (IBV_ACCESS_LOCAL_WRITE
                | IBV_ACCESS_REMOTE_WRITE
                | IBV_ACCESS_REMOTE_READ) as c_uint,
            ..Default::default()
        };
        // SAFETY: `handles.qp` and `qp_attr` are valid.
        let rc = unsafe {
            (handles.api.modify_qp)(
                handles.qp,
                &mut qp_attr,
                IBV_QP_STATE | IBV_QP_PKEY_INDEX | IBV_QP_PORT | IBV_QP_ACCESS_FLAGS,
            )
        };
        if rc != 0 {
            return Err(std::io::Error::from_raw_os_error(rc).into());
        }

        // SAFETY: `tx_mr` and `rx_mr` were validated non-null above.
        let (tx_lkey, rx_lkey) = unsafe { ((*handles.tx_mr).lkey, (*handles.rx_mr).lkey) };
        let tx_base = handles._tx_region.as_mut_slice().as_mut_ptr() as u64;
        let rx_base = handles._rx_region.as_mut_slice().as_mut_ptr() as u64;

        let mut rx_sges = Box::new([IbvSge::default(); RX_SLOTS]);
        let mut rx_wrs: Box<[IbvRecvWr; RX_SLOTS]> = Box::new(std::array::from_fn(|i| IbvRecvWr {
            wr_id: i as u64,
            next: std::ptr::null_mut(),
            sg_list: std::ptr::null_mut(),
            num_sge: 1,
        }));
        for i in 0..RX_SLOTS {
            rx_sges[i] = IbvSge {
                addr: rx_base + (i * SLOT_BYTES) as u64,
                length: SLOT_BYTES as u32,
                lkey: rx_lkey,
            };
            rx_wrs[i].sg_list = &mut rx_sges[i];
            rx_wrs[i].next = if i + 1 < RX_SLOTS {
                &mut rx_wrs[i + 1]
            } else {
                std::ptr::null_mut()
            };
        }
        let mut bad: *mut IbvRecvWr = std::ptr::null_mut();
        // SAFETY: `handles.qp` is in `INIT`, `rx_wrs` and `rx_sges` remain pinned inside `Box`.
        let post_rc = unsafe {
            let f = (*(*handles.qp).context)
                .ops
                .post_recv
                .ok_or(Error::Protocol("missing post_recv op"))?;
            f(handles.qp, &mut rx_wrs[0], &mut bad)
        };
        if post_rc != 0 {
            return Err(std::io::Error::from_raw_os_error(post_rc).into());
        }
        for wr in rx_wrs.iter_mut() {
            wr.next = std::ptr::null_mut();
        }

        if comp_fd.is_some() {
            // SAFETY: `handles.recv_cq` is valid; request initial completion notification.
            unsafe {
                if let Some(notify) = (*(*handles.recv_cq).context).ops.req_notify_cq {
                    let _ = notify(handles.recv_cq, 0);
                }
            }
        }

        // SAFETY: `handles.qp` is valid.
        let qpn = unsafe { (*handles.qp).qp_num };
        let psn = (qpn ^ (std::process::id().wrapping_mul(2_654_435_761))) & 0x00FF_FFFF;
        let mtu = (port_attr.active_mtu.clamp(IBV_MTU_256, IBV_MTU_4096)) as u8;
        let speed_mbps = infer_port_speed_mbps(&port_attr, is_tb);

        Ok(Self {
            handles,
            local: RdmaQpMetadata {
                qpn,
                psn,
                lid: port_attr.lid,
                mtu,
                gid_index,
                gid,
                guid,
                is_thunderbolt: is_tb,
                speed_mbps,
            },
            tx_base,
            tx_lkey,
            rx_base,
            rx_lkey,
            rx_sges,
            rx_wrs,
            comp_fd,
            max_inline_data,
        })
    }

    pub fn local_metadata(&self) -> RdmaQpMetadata {
        self.local
    }

    /// Transition the prepared QP through `RTR` -> `RTS` using the peer's metadata.
    pub fn connect(
        self,
        remote: &RdmaQpMetadata,
        mut caps: LinkCapabilities,
        rx_cap: usize,
    ) -> Result<RdmaVerbsLink> {
        let path_mtu = c_int::from(self.local.mtu.min(remote.mtu).max(IBV_MTU_256 as u8));
        let mut rtr_attr = IbvQpAttr {
            qp_state: IBV_QPS_RTR,
            path_mtu,
            dest_qp_num: remote.qpn,
            rq_psn: remote.psn,
            max_dest_rd_atomic: 1,
            min_rnr_timer: 12,
            ah_attr: IbvAhAttr {
                grh: IbvGlobalRoute {
                    dgid: IbvGid { raw: remote.gid },
                    flow_label: 0,
                    sgid_index: self.local.gid_index,
                    hop_limit: 1,
                    traffic_class: 0,
                },
                dlid: remote.lid,
                sl: 0,
                src_path_bits: 0,
                static_rate: 0,
                is_global: 1,
                port_num: 1,
            },
            ..Default::default()
        };
        // SAFETY: `self.handles.qp` is in `INIT` state and `rtr_attr` matches TN3205 RTR fields.
        let rtr_rc = unsafe {
            (self.handles.api.modify_qp)(
                self.handles.qp,
                &mut rtr_attr,
                IBV_QP_STATE
                    | IBV_QP_AV
                    | IBV_QP_PATH_MTU
                    | IBV_QP_DEST_QPN
                    | IBV_QP_RQ_PSN
                    | IBV_QP_MAX_DEST_RD_ATOMIC
                    | IBV_QP_MIN_RNR_TIMER,
            )
        };
        if rtr_rc != 0 {
            return Err(std::io::Error::from_raw_os_error(rtr_rc).into());
        }

        let mut rts_attr = IbvQpAttr {
            qp_state: IBV_QPS_RTS,
            timeout: 14,
            retry_cnt: 7,
            rnr_retry: 7,
            sq_psn: self.local.psn,
            max_rd_atomic: 1,
            ..Default::default()
        };
        // SAFETY: `self.handles.qp` is in `RTR` state.
        let rts_rc = unsafe {
            (self.handles.api.modify_qp)(
                self.handles.qp,
                &mut rts_attr,
                IBV_QP_STATE
                    | IBV_QP_TIMEOUT
                    | IBV_QP_RETRY_CNT
                    | IBV_QP_RNR_RETRY
                    | IBV_QP_SQ_PSN
                    | IBV_QP_MAX_QP_RD_ATOMIC,
            )
        };
        if rts_rc != 0 {
            return Err(std::io::Error::from_raw_os_error(rts_rc).into());
        }

        caps.transport_kind = TransportKind::ThunderboltRdma;
        let s = self.local.speed_mbps.min(remote.speed_mbps);
        caps.speed_mbps = if s > 0 { s } else { 40_000 };
        caps.rx_speed_mbps = caps.speed_mbps;
        caps.kernel_copies = false;
        caps.fixed_buffers = true;
        caps.sqpoll = false;
        caps.zero_copy_dma = true;

        Ok(RdmaVerbsLink {
            handles: self.handles,
            caps,
            pool: PacketPool::new(rx_cap.max(RX_SLOTS)),
            tx_base: self.tx_base,
            tx_lkey: self.tx_lkey,
            rx_base: self.rx_base,
            _rx_lkey: self.rx_lkey,
            _rx_sges: self.rx_sges,
            rx_wrs: self.rx_wrs,
            tx_free_mask: u64::MAX,
            tx_in_flight: [(0, 0); TX_SLOTS],
            next_id: 1,
            pending_rx: [(0, 0); 32],
            pending_rx_head: 0,
            pending_rx_len: 0,
            closed: false,
            comp_fd: self.comp_fd,
            poll_send_first: false,
            max_inline_data: self.max_inline_data,
        })
    }
}
