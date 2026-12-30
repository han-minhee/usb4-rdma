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
use std::{ffi::c_uint, os::fd::RawFd, sync::Arc};
use usb4_proto::{Error, Result, protocol::PacketPool};

use super::transport::*;
use super::*;

mod connect;
mod device;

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
        let (ctx, port_attr, guid, is_tb) =
            device::select_active_device(&api, device_name, local_ip, prefer_thunderbolt)?;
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
}
